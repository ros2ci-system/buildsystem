// Copyright 2026 The ros2ci authors
// SPDX-License-Identifier: Apache-2.0

//! The coordinator's two HTTP interfaces.
//!
//! The **worker API** is what workers call: Register, Claim, Report,
//! Finish and artifact upload. Every call but Register needs the session
//! token that Register returned.
//!
//! The **admin API** submits and inspects jobs, controls the system and
//! issues tokens. Every call needs a token, whose class decides what it
//! may do; see [`control`]. It listens on its own address and may face
//! the internet.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use ci_crypto::{base64_decode, hex_encode, random_token, sha256, Sha256};
use ci_http::server::{path_segments, Request, Response};
use ci_json::Value;
use ci_postgres::Error as DbError;
use ci_protocol::job::{is_plain_file_name, set_context_sha256};
use ci_protocol::{
    is_safe_artifact_path, Action, Image, JobDescription, Outcome, Source, PROTOCOL_VERSION,
};

use crate::db::{self, AdminToken, Artifact, Db, JobOrigin, Requeue, Worker};

pub mod alerts;
mod archive;
mod ci;
pub mod control;
mod docs;
pub mod health;
pub mod publish;
mod reconciler;
mod repositories;
pub mod stored;

/// Largest JSON request body accepted. A Report carries a chunk of log,
/// so this also bounds how much log one Report can deliver.
const MAX_JSON_BODY: usize = 8 * 1024 * 1024;

pub struct Settings {
    pub data_dir: PathBuf,
    /// How long a job stays claimed without a Report.
    pub lease_seconds: i64,
    /// How often workers are asked to Report.
    pub report_interval_seconds: i64,
    /// How often idle workers are asked to Claim.
    pub claim_interval_seconds: i64,
    /// A job is given up on after this many infrastructure failures.
    pub max_infrastructure_failures: i64,
    /// The delay before the first retry; it doubles each time.
    pub retry_backoff_seconds: i64,
    /// Largest single artifact accepted.
    pub max_artifact_bytes: u64,
    /// How many of the last records of main keep their builds stored,
    /// so that main can be set back to them.
    pub main_records_kept: i64,
    /// The origin of the site, which alone may call the admin API from
    /// a browser.
    pub site_origin: Option<String>,
    /// The address of the admin API as the site's visitors reach it.
    pub api_url: Option<String>,
    /// The address readers find the documentation of packages at.
    pub docs_url: Option<String>,
    /// The stages of every repository that go to the store.
    pub stored_stages: Vec<crate::repo::Stage>,
    /// How long the store keeps a package file after its stage stopped
    /// listing it.
    pub superseded_kept_seconds: i64,
}

pub struct Coordinator {
    pub db: Db,
    pub settings: Settings,
    /// The key that signs repository indexes. Without one, nothing can
    /// be published.
    pub signing_key: Option<ci_openpgp::SigningKey>,
    /// Held while a repository changes, so that two publishes cannot
    /// write one index at the same time.
    pub publishing: std::sync::Mutex<()>,
    /// Held during a step of the reconciler, so that two never overlap.
    pub reconciling: std::sync::Mutex<()>,
    /// How long the reconciler's last step took, in milliseconds.
    pub reconcile_millis: std::sync::atomic::AtomicU64,
    /// For asking forges which commit a branch is at.
    pub forges: ci_net::Connector,
    /// Where the state is published for the site to read, if anywhere.
    pub publisher: Option<publish::Publisher>,
    /// Where the documentation of packages is published, if anywhere.
    /// Never where the site is.
    pub docs_store: Option<ci_s3::Client>,
    /// How the coordinator, PostgreSQL and the workers are doing.
    pub health: health::Health,
    /// Whom to tell when something is wrong, and how soon.
    pub alerts: alerts::Alerts,
}

/// An error reply: a status and a message for the caller.
struct Reject(u16, String);

thread_local! {
    /// What the call this thread is answering has done, in words.
    static DONE: std::cell::RefCell<Vec<String>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// Says in the log what a caller of the admin API did, and keeps it for
/// the record of the call.
fn did(who: &str, what: std::fmt::Arguments<'_>) {
    let what = what.to_string();
    eprintln!("admin {who:?}: {what}");
    DONE.with(|done| done.borrow_mut().push(what));
}

impl From<DbError> for Reject {
    fn from(e: DbError) -> Reject {
        // The detail goes to the coordinator's own log, not to the caller.
        eprintln!("error: database: {e}");
        Reject(500, "internal error".to_string())
    }
}

impl From<io::Error> for Reject {
    fn from(e: io::Error) -> Reject {
        eprintln!("error: storage: {e}");
        Reject(500, "internal error".to_string())
    }
}

fn reject(status: u16, message: &str) -> Reject {
    Reject(status, message.to_string())
}

fn to_response(result: Result<Response, Reject>) -> Response {
    match result {
        Ok(response) => response,
        Err(Reject(status, message)) => Response::json(
            status,
            Value::object([("error", Value::from(message))]).to_json(),
        ),
    }
}

fn json_ok(value: Value) -> Response {
    Response::json(200, value.to_json())
}

fn read_json(request: &mut Request<'_>) -> Result<Value, Reject> {
    let body = request
        .body_bytes(MAX_JSON_BODY)
        .map_err(|_| reject(400, "could not read the request body"))?
        .ok_or_else(|| reject(413, "the request body is too large"))?;
    let value = ci_json::parse_bytes(&body).map_err(|e| Reject(400, e.to_string()))?;
    if value.as_object().is_none() {
        return Err(reject(400, "the request body must be a JSON object"));
    }
    Ok(value)
}

fn str_field<'a>(value: &'a Value, name: &str) -> Result<&'a str, Reject> {
    value
        .get(name)
        .and_then(Value::as_str)
        .ok_or_else(|| Reject(400, format!("\"{name}\" must be a string")))
}

fn int_field(value: &Value, name: &str) -> Result<i64, Reject> {
    value
        .get(name)
        .and_then(Value::as_i64)
        .ok_or_else(|| Reject(400, format!("\"{name}\" must be a whole number")))
}

/// A short name used to match jobs to workers: a pool, an operating
/// system or an architecture.
fn is_label(text: &str) -> bool {
    !text.is_empty()
        && text.len() <= 64
        && text
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-' || c == '_')
}

/// A job description with this coordinator's key given to each of its
/// `repositories` that has none. A repository without a key is one of
/// the coordinator's own: its packages are checked against the key the
/// coordinator signs with. A description that names no such repository
/// comes back as it is, and so does any when there is no key.
fn with_repository_keys(description: &Value, key: Option<&str>) -> Value {
    let Some(key) = key else {
        return description.clone();
    };
    let keyed = |repository: &Value| match repository {
        Value::Object(members) if repository.get("key").is_none() => {
            let mut members = members.clone();
            members.push(("key".to_string(), Value::from(key)));
            Value::Object(members)
        }
        other => other.clone(),
    };
    let member = |value: &Value, name: &str, change: &dyn Fn(&Value) -> Value| match value {
        Value::Object(members) => Value::Object(
            members
                .iter()
                .map(|(existing, value)| match existing == name {
                    true => (existing.clone(), change(value)),
                    false => (existing.clone(), value.clone()),
                })
                .collect(),
        ),
        other => other.clone(),
    };
    member(description, "parameters", &|parameters| {
        member(
            parameters,
            "repositories",
            &|repositories| match repositories {
                Value::Array(list) => Value::Array(list.iter().map(keyed).collect()),
                other => other.clone(),
            },
        )
    })
}

/// Tokens are stored only as hashes, so a copy of the database does not
/// give anyone a working token.
fn token_hash(token: &str) -> String {
    hex_encode(&sha256(token.as_bytes()))
}

impl Coordinator {
    // -----------------------------------------------------------------
    // Worker API
    // -----------------------------------------------------------------

    pub fn handle_worker(&self, request: &mut Request<'_>) -> Response {
        to_response(self.route_worker(request))
    }

    fn route_worker(&self, request: &mut Request<'_>) -> Result<Response, Reject> {
        let path = request.path.clone();
        let segments = path_segments(&path);
        match (request.method.as_str(), segments.as_slice()) {
            ("POST", ["worker", "v1", "register"]) => self.register(request),
            ("POST", ["worker", "v1", "claim"]) => {
                let worker = self.authenticate(request)?;
                // An old worker sends nothing with a Claim.
                if let Ok(body) = read_json(request) {
                    self.note_worker_health(worker.id, &body);
                }
                self.claim(&worker)
            }
            ("POST", ["worker", "v1", "report"]) => {
                let worker = self.authenticate(request)?;
                self.report(&worker, request)
            }
            ("POST", ["worker", "v1", "finish"]) => {
                let worker = self.authenticate(request)?;
                self.finish(&worker, request)
            }
            (
                "PUT",
                ["worker", "v1", "jobs", job_id, "attempts", attempt, "artifacts", rest @ ..],
            ) if !rest.is_empty() => {
                let worker = self.authenticate(request)?;
                let job_id: i64 = job_id.parse().map_err(|_| reject(404, "no such job"))?;
                let attempt: i64 = attempt
                    .parse()
                    .map_err(|_| reject(404, "no such attempt"))?;
                self.upload_artifact(&worker, job_id, attempt, &rest.join("/"), request)
            }
            ("GET", ["worker", "v1", "jobs", job_id, "attempts", attempt, "files", name]) => {
                let worker = self.authenticate(request)?;
                let job_id: i64 = job_id.parse().map_err(|_| reject(404, "no such job"))?;
                let attempt: i64 = attempt
                    .parse()
                    .map_err(|_| reject(404, "no such attempt"))?;
                self.download_stored_file(&worker, job_id, attempt, name)
            }
            ("GET", ["worker", "v1", "jobs", job_id, "attempts", attempt, "archive", sha256]) => {
                let worker = self.authenticate(request)?;
                let job_id: i64 = job_id.parse().map_err(|_| reject(404, "no such job"))?;
                let attempt: i64 = attempt
                    .parse()
                    .map_err(|_| reject(404, "no such attempt"))?;
                self.download_archived(&worker, job_id, attempt, sha256)
            }
            _ => Err(reject(404, "not found")),
        }
    }

    /// Serves a stored file to the worker running a job that reads it.
    /// No other worker, and no other job, can fetch it: that is what
    /// keeps a private input, such as a license, to the jobs that were
    /// given it.
    fn download_stored_file(
        &self,
        worker: &Worker,
        job_id: i64,
        attempt: i64,
        name: &str,
    ) -> Result<Response, Reject> {
        let description = self
            .db
            .held_job_description(job_id, worker.id, attempt)?
            .ok_or_else(|| reject(409, "this job no longer belongs to this worker"))?;
        let job = JobDescription::parse(&description).map_err(|e| {
            eprintln!("error: job {job_id} has an unreadable description: {e}");
            reject(500, "internal error")
        })?;
        if !job.stored_files().contains(&name) {
            return Err(reject(404, "this job does not read that file"));
        }
        let stored = self
            .db
            .stored_file(name)?
            .ok_or_else(|| reject(404, "no such stored file"))?;
        let file = File::open(self.stored_file_path(name))?;
        Ok(Response::file(
            "application/octet-stream",
            file,
            stored.size as u64,
        ))
    }

    fn authenticate(&self, request: &Request<'_>) -> Result<Worker, Reject> {
        let token = request
            .bearer_token()
            .ok_or_else(|| reject(401, "a session token is required"))?;
        self.db
            .authenticate_worker(&token_hash(token))?
            .ok_or_else(|| reject(401, "unknown session token"))
    }

    fn register(&self, request: &mut Request<'_>) -> Result<Response, Reject> {
        let enrolment = request
            .bearer_token()
            .ok_or_else(|| reject(401, "an enrolment token is required"))?
            .to_string();
        let body = read_json(request)?;
        if int_field(&body, "protocol_version")? != PROTOCOL_VERSION {
            return Err(Reject(
                400,
                format!("this coordinator speaks protocol version {PROTOCOL_VERSION}"),
            ));
        }
        let os = str_field(&body, "os")?;
        let arch = str_field(&body, "arch")?;
        // An old worker does not say who it is.
        let identity = body.get("identity").and_then(Value::as_str).unwrap_or("");
        if identity.len() > 128 || identity.chars().any(|c| !c.is_ascii_graphic()) {
            return Err(reject(400, "\"identity\" must be a short plain name"));
        }
        if !is_label(os) || !is_label(arch) {
            return Err(reject(
                400,
                "\"os\" and \"arch\" must be short lower-case names",
            ));
        }
        if self
            .db
            .worker_is_disconnected(&token_hash(&enrolment), identity)?
        {
            return Err(reject(
                403,
                "this worker was disconnected; an operator must reconnect it",
            ));
        }
        let session = random_token(32);
        let worker = self
            .db
            .register_worker(
                &token_hash(&enrolment),
                &token_hash(&session),
                os,
                arch,
                identity,
            )?
            .ok_or_else(|| reject(401, "unknown enrolment token"))?;
        eprintln!(
            "worker {} registered: pool {}, {}/{}",
            worker.id, worker.pool, worker.os, worker.arch
        );
        Ok(json_ok(Value::object([
            ("worker_id", Value::Int(worker.id)),
            ("session_token", Value::from(session)),
            ("pool", Value::from(worker.pool)),
            (
                "claim_interval_seconds",
                Value::Int(self.settings.claim_interval_seconds),
            ),
        ])))
    }

    fn claim(&self, worker: &Worker) -> Result<Response, Reject> {
        // A draining worker only asks again after finishing what it had,
        // so this is the moment it is idle and can stop.
        if worker.draining {
            eprintln!("worker {} told to shut down: it is draining", worker.id);
            return Ok(json_ok(Value::object([
                ("job", Value::Null),
                ("shut_down", Value::Bool(true)),
            ])));
        }
        let Some(job) = self.db.claim_job(worker, self.settings.lease_seconds)? else {
            return Ok(json_ok(Value::object([("job", Value::Null)])));
        };
        // The stored description was validated when the job was
        // submitted, so it parses.
        let mut description = ci_json::parse(&job.description).map_err(|e| {
            eprintln!("error: job {} has an unreadable description: {e}", job.id);
            reject(500, "internal error")
        })?;
        // A stored build context is named, not pinned, in the stored
        // description. The worker is told its hash as of now, which is
        // also what names the image the recipe makes.
        if let Ok(parsed) = JobDescription::parse(&job.description) {
            if let Image::Build(build) = &parsed.image {
                if let Source::Stored(name) = &build.context {
                    if let Some(stored) = self.db.stored_file(name)? {
                        set_context_sha256(&mut description, &stored.sha256);
                    }
                }
            }
        }
        eprintln!(
            "job {} attempt {} claimed by worker {}",
            job.id, job.attempt, worker.id
        );
        Ok(json_ok(Value::object([(
            "job",
            Value::object([
                ("job_id", Value::Int(job.id)),
                ("attempt", Value::Int(job.attempt)),
                ("description", description),
                (
                    "report_interval_seconds",
                    Value::Int(self.settings.report_interval_seconds),
                ),
            ]),
        )])))
    }

    fn report(&self, worker: &Worker, request: &mut Request<'_>) -> Result<Response, Reject> {
        let body = read_json(request)?;
        self.note_worker_health(worker.id, &body);
        let job_id = int_field(&body, "job_id")?;
        let attempt = int_field(&body, "attempt")?;
        let offset = int_field(&body, "log_offset")?;
        let chunk = match body.get("log_base64") {
            None => Vec::new(),
            Some(value) => value
                .as_str()
                .and_then(base64_decode)
                .ok_or_else(|| reject(400, "\"log_base64\" must be base64"))?,
        };
        if offset < 0 {
            return Err(reject(400, "\"log_offset\" must not be negative"));
        }

        let log_path = self.log_path(job_id, attempt);
        let result = self.db.with(|c| {
            c.transaction(|c| -> Result<(Action, i64), DbError> {
                let Some(job) = db::lock_job(c, job_id)? else {
                    return Ok((Action::Abandon, 0));
                };
                if !job.held_by(worker.id, attempt) {
                    return Ok((Action::Abandon, 0));
                }
                // The row lock makes this the only writer of the log.
                let stored = append_log(&log_path, job.log_bytes as u64, offset as u64, &chunk)
                    .map_err(DbError::Io)? as i64;
                db::renew_lease(c, job_id, stored, self.settings.lease_seconds)?;
                let action = if job.cancel_requested {
                    Action::Cancel
                } else {
                    Action::Continue
                };
                Ok((action, stored))
            })
        })?;
        let (action, stored) = result;
        Ok(json_ok(Value::object([
            ("action", Value::from(action.as_str())),
            // Where the next chunk should start. If a Report was lost,
            // this tells the worker what to send again.
            ("log_offset", Value::Int(stored)),
        ])))
    }

    fn finish(&self, worker: &Worker, request: &mut Request<'_>) -> Result<Response, Reject> {
        let body = read_json(request)?;
        let job_id = int_field(&body, "job_id")?;
        let attempt = int_field(&body, "attempt")?;
        let outcome = Outcome::parse(str_field(&body, "outcome")?)
            .ok_or_else(|| reject(400, "unknown \"outcome\""))?;
        let exit_code = match body.get("exit_code") {
            None | Some(Value::Null) => None,
            Some(value) => Some(
                value
                    .as_i64()
                    .ok_or_else(|| reject(400, "\"exit_code\" must be a whole number or null"))?,
            ),
        };
        let message = body.get("message").and_then(Value::as_str).unwrap_or("");
        let image_id = body.get("image_id").and_then(Value::as_str).unwrap_or("");
        let mut manifest = Vec::new();
        if let Some(list) = body.get("artifacts") {
            for item in list
                .as_array()
                .ok_or_else(|| reject(400, "\"artifacts\" must be an array"))?
            {
                manifest.push(Artifact {
                    path: str_field(item, "path")?.to_string(),
                    size: int_field(item, "size")?,
                    sha256: str_field(item, "sha256")?.to_string(),
                });
            }
        }

        enum Done {
            Acknowledged,
            Abandon,
            BadManifest(String),
        }
        let settings = &self.settings;
        let done = self.db.with(|c| {
            c.transaction(|c| -> Result<Done, DbError> {
                let Some(job) = db::lock_job(c, job_id)? else {
                    return Ok(Done::Abandon);
                };
                // A Finish that is sent again after its reply was lost
                // finds the job already finished by the same attempt.
                if job.state != "running"
                    && job.attempt == attempt
                    && job.worker_id == Some(worker.id)
                {
                    return Ok(Done::Acknowledged);
                }
                if !job.held_by(worker.id, attempt) {
                    return Ok(Done::Abandon);
                }
                // Every artifact the worker lists must have arrived, with
                // the size and hash the worker says it sent.
                let stored = db::artifacts_of(c, job_id, attempt)?;
                for claimed in &manifest {
                    match stored.iter().find(|a| a.path == claimed.path) {
                        Some(a)
                            if a.size == claimed.size
                                && a.sha256.eq_ignore_ascii_case(&claimed.sha256) => {}
                        Some(_) => {
                            return Ok(Done::BadManifest(format!(
                                "artifact {:?} does not match what was uploaded",
                                claimed.path
                            )))
                        }
                        None => {
                            return Ok(Done::BadManifest(format!(
                                "artifact {:?} was never uploaded",
                                claimed.path
                            )))
                        }
                    }
                }
                if outcome == Outcome::InfrastructureFailure {
                    let result = db::infrastructure_failure(
                        c,
                        job_id,
                        job.infrastructure_failures,
                        message,
                        image_id,
                        settings.max_infrastructure_failures,
                        settings.retry_backoff_seconds,
                    )?;
                    eprintln!(
                        "job {job_id} attempt {attempt}: infrastructure failure ({message}); {}",
                        match result {
                            Requeue::Requeued => "requeued",
                            Requeue::GaveUp => "giving up",
                        }
                    );
                } else {
                    db::finish_job(c, job_id, outcome, exit_code, message, image_id)?;
                    eprintln!("job {job_id} attempt {attempt}: {}", outcome.as_str());
                }
                Ok(Done::Acknowledged)
            })
        })?;
        match done {
            Done::Acknowledged => Ok(json_ok(Value::object([(
                "acknowledged",
                Value::Bool(true),
            )]))),
            Done::Abandon => Err(reject(409, "this job no longer belongs to this worker")),
            Done::BadManifest(message) => Err(Reject(400, message)),
        }
    }

    fn upload_artifact(
        &self,
        worker: &Worker,
        job_id: i64,
        attempt: i64,
        path: &str,
        request: &mut Request<'_>,
    ) -> Result<Response, Reject> {
        if !is_safe_artifact_path(path) {
            return Err(reject(400, "the artifact path is not allowed"));
        }
        if !self.db.job_held_by(job_id, worker.id, attempt)? {
            return Err(reject(409, "this job no longer belongs to this worker"));
        }
        if request
            .content_length
            .is_some_and(|len| len > self.settings.max_artifact_bytes)
        {
            return Err(reject(413, "the artifact is too large"));
        }
        let target = self.artifact_dir(job_id, attempt).join(path);
        let parent = target
            .parent()
            .ok_or_else(|| reject(400, "bad artifact path"))?;
        fs::create_dir_all(parent)?;
        // Written under a temporary name and renamed, so a half-received
        // file is never visible under its real name.
        let temporary = parent.join(format!(".upload-{}", random_token(8)));
        let received = receive_file(&temporary, request.body, self.settings.max_artifact_bytes);
        let (size, digest) = match received {
            Ok(Some(result)) => result,
            Ok(None) => {
                let _ = fs::remove_file(&temporary);
                return Err(reject(413, "the artifact is too large"));
            }
            Err(e) => {
                let _ = fs::remove_file(&temporary);
                // Most likely the worker's connection broke mid-upload.
                return Err(Reject(400, format!("the upload did not complete: {e}")));
            }
        };
        if request.content_length.is_some_and(|len| len != size) {
            let _ = fs::remove_file(&temporary);
            return Err(reject(400, "the upload did not complete"));
        }
        fs::rename(&temporary, &target)?;
        let artifact = Artifact {
            path: path.to_string(),
            size: size as i64,
            sha256: hex_encode(&digest),
        };
        self.db.record_artifact(job_id, attempt, &artifact)?;
        Ok(json_ok(Value::object([
            ("size", Value::Int(artifact.size)),
            ("sha256", Value::from(artifact.sha256)),
        ])))
    }

    // -----------------------------------------------------------------
    // Admin API
    // -----------------------------------------------------------------

    pub fn handle_admin(&self, request: &mut Request<'_>) -> Response {
        // A page of the site calls from another origin, and a browser
        // lets it only if the answer names that origin. No other origin
        // is ever named.
        let origin = request
            .header("origin")
            .filter(|origin| self.settings.site_origin.as_deref() == Some(*origin))
            .map(str::to_string);
        let mut response = if request.method == "OPTIONS" {
            // What a browser asks before the call itself. It carries no
            // token, so from anywhere but the site it is one more call
            // without one.
            match &origin {
                Some(_) => {
                    let mut response = Response::empty(204);
                    response.headers = vec![
                        ("Access-Control-Allow-Methods", "GET, POST".to_string()),
                        (
                            "Access-Control-Allow-Headers",
                            "authorization, content-type".to_string(),
                        ),
                        ("Access-Control-Max-Age", "600".to_string()),
                    ];
                    response
                }
                None => to_response(Err(reject(401, "a token is required"))),
            }
        } else {
            to_response(self.route_admin(request))
        };
        if let Some(origin) = origin {
            response
                .headers
                .push(("Access-Control-Allow-Origin", origin));
        }
        response.headers.push(("Vary", "Origin".to_string()));
        response
    }

    fn route_admin(&self, request: &mut Request<'_>) -> Result<Response, Reject> {
        // Checked before anything else, so that an unauthenticated caller
        // learns nothing, not even which paths exist.
        let token = request
            .bearer_token()
            .ok_or_else(|| reject(401, "a token is required"))?;
        // A token is 32 random bytes in hexadecimal. Anything else is
        // refused without asking the database.
        if token.len() != 64 || !token.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(reject(401, "unknown token"));
        }
        let caller = self
            .db
            .authenticate_admin(&token_hash(token))?
            .ok_or_else(|| reject(401, "unknown token"))?;
        let class = control::Class::parse(&caller.class).ok_or_else(|| {
            eprintln!(
                "error: token {} has the unknown class {:?}",
                caller.id, caller.class
            );
            reject(500, "internal error")
        })?;

        let path = request.path.clone();
        let method = request.method.clone();
        DONE.with(|done| done.borrow_mut().clear());
        let result = control::check(class, control::needed(&method, &path_segments(&path)))
            .and_then(|()| self.route_admin_call(&caller, class, &path, request));
        // Who did what. A plain read is not kept.
        if method != "GET" {
            let status = match &result {
                Ok(response) => response.status,
                Err(Reject(status, _)) => *status,
            };
            let action = DONE.with(|done| done.borrow_mut().join("; "));
            if let Err(e) = self
                .db
                .record_admin_call(&caller, &method, &path, status, &action)
            {
                eprintln!("error: recording a call of the admin API: {e}");
            }
        }
        result
    }

    fn route_admin_call(
        &self,
        caller: &AdminToken,
        class: control::Class,
        path: &str,
        request: &mut Request<'_>,
    ) -> Result<Response, Reject> {
        let admin = caller.name.as_str();
        let segments = path_segments(path);
        let job = |text: &str| text.parse::<i64>().map_err(|_| reject(404, "no such job"));
        // A submitter is refused a job that is not its own.
        let own_job = |text: &str| -> Result<i64, Reject> {
            let id = job(text)?;
            self.check_job_is_callers(caller, class, id)?;
            Ok(id)
        };
        let token_id = |text: &str| {
            text.parse::<i64>()
                .map_err(|_| reject(404, "no such token"))
        };
        match (request.method.as_str(), segments.as_slice()) {
            ("GET", ["admin", "v1", "whoami"]) => self.whoami(caller),
            ("GET", ["admin", "v1", "calls"]) => self.list_admin_calls(&request.query.clone()),
            ("GET", ["admin", "v1", "admin-tokens"]) => self.list_admin_tokens(),
            ("POST", ["admin", "v1", "admin-tokens"]) => self.create_admin_token(admin, request),
            ("GET", ["admin", "v1", "templates"]) => self.list_templates(caller, class),
            ("GET", ["admin", "v1", "templates", name]) => self.show_template(caller, class, name),
            ("PUT", ["admin", "v1", "templates", name]) => self.put_template(admin, name, request),
            ("DELETE", ["admin", "v1", "templates", name]) => self.delete_template(admin, name),
            ("POST", ["admin", "v1", "templates", name, "jobs"]) => {
                self.start_from_template(caller, class, name, request)
            }
            ("POST", ["admin", "v1", "jobs", id, "rerun"]) => {
                self.rerun_job(caller, class, job(id)?)
            }
            ("PUT", ["admin", "v1", "ci"]) => self.configure_ci(admin, request),
            ("GET", ["admin", "v1", "ci"]) => self.ci_status(),
            ("GET", ["admin", "v1", "ci", "runs"]) => self.list_ci_runs(caller, class),
            ("POST", ["admin", "v1", "ci", "runs"]) => self.start_ci_run(caller, class, request),
            ("GET", ["admin", "v1", "ci", "runs", id]) => self.show_ci_run(caller, class, job(id)?),
            ("POST", ["admin", "v1", "ci", "runs", id, "cancel"]) => {
                self.cancel_ci_run(caller, class, job(id)?)
            }
            ("GET", ["admin", "v1", "ci", "changes", id]) => self.show_ci_change(job(id)?),
            ("POST", ["admin", "v1", "ci", "runs", id, "rerun"]) => {
                self.rerun_ci_run(caller, class, job(id)?)
            }
            ("POST", ["admin", "v1", "workers", id, "disconnect"]) => {
                self.disconnect_worker(admin, id)
            }
            ("POST", ["admin", "v1", "workers", id, "reconnect"]) => {
                self.reconnect_worker(admin, id)
            }
            ("GET", ["admin", "v1", "pools"]) => self.list_pools(),
            ("POST", ["admin", "v1", "pools", pool, "pause"]) => self.pause_pool(admin, pool, true),
            ("POST", ["admin", "v1", "pools", pool, "resume"]) => {
                self.pause_pool(admin, pool, false)
            }
            ("POST", ["admin", "v1", "admin-tokens", id, "revoke"]) => {
                let id = token_id(id)?;
                if !self.db.revoke_admin_token(id)? {
                    return Err(reject(404, "no such token"));
                }
                did(admin, format_args!("revoked admin token {id}"));
                Ok(json_ok(Value::object([("revoked", Value::Bool(true))])))
            }
            ("POST", ["admin", "v1", "worker-tokens"]) => self.create_worker_token(admin, request),
            ("POST", ["admin", "v1", "worker-tokens", id, "revoke"]) => {
                let id = token_id(id)?;
                if !self.db.revoke_worker_token(id)? {
                    return Err(reject(404, "no such token"));
                }
                did(admin, format_args!("revoked worker token {id}"));
                Ok(json_ok(Value::object([("revoked", Value::Bool(true))])))
            }
            ("GET", ["admin", "v1", "workers"]) => self.list_workers(),
            ("POST", ["admin", "v1", "workers", id, "drain"]) => {
                let id = id
                    .parse::<i64>()
                    .map_err(|_| reject(404, "no such worker"))?;
                if !self.db.drain_worker(id)? {
                    return Err(reject(404, "no such worker"));
                }
                did(admin, format_args!("draining worker {id}"));
                Ok(json_ok(Value::object([("draining", Value::Bool(true))])))
            }
            ("GET", ["admin", "v1", "alerts"]) => self.alert_status(),
            ("POST", ["admin", "v1", "alerts", "test"]) => self.alert_test(admin, request),
            ("GET", ["admin", "v1", "files"]) => self.list_stored_files(),
            ("GET", ["admin", "v1", "docs"]) => self.list_docs(),
            ("PUT", ["admin", "v1", "files", name]) => self.put_stored_file(admin, name, request),
            ("DELETE", ["admin", "v1", "files", name]) => {
                if !is_plain_file_name(name) || !self.db.delete_stored_file(name)? {
                    return Err(reject(404, "no such stored file"));
                }
                let _ = fs::remove_file(self.stored_file_path(name));
                did(admin, format_args!("deleted stored file {name}"));
                Ok(json_ok(Value::object([("deleted", Value::Bool(true))])))
            }
            ("POST", ["admin", "v1", "jobs"]) => self.submit_job(caller, request),
            ("GET", ["admin", "v1", "jobs", id]) => self.job_status(own_job(id)?),
            ("POST", ["admin", "v1", "jobs", id, "cancel"]) => self.cancel_job(admin, own_job(id)?),
            ("GET", ["admin", "v1", "jobs", id, "log"]) => self.job_log(own_job(id)?),
            ("GET", ["admin", "v1", "jobs", id, "artifacts", rest @ ..]) if !rest.is_empty() => {
                self.job_artifact(own_job(id)?, &rest.join("/"))
            }
            ("PUT", ["admin", "v1", "reconciler"]) => self.configure_reconciler(admin, request),
            ("GET", ["admin", "v1", "reconciler"]) => self.reconciler_status(),
            ("POST", ["admin", "v1", "reconciler", "rebuild"]) => {
                self.rebuild_package(admin, request)
            }
            ("POST", ["admin", "v1", "reconciler", "tools", "rebuild"]) => {
                self.rebuild_tool(admin, request)
            }
            ("POST", ["admin", "v1", "reconciler", "intake"]) => self.retry_intake(admin, request),
            ("DELETE", ["admin", "v1", "reconciler", "distributions", name]) => {
                self.remove_distribution(admin, name)
            }
            ("POST", ["admin", "v1", "archive"]) => self.archive_release(admin, request),
            ("GET", ["admin", "v1", "archive", rosdistro]) => self.archived_releases(rosdistro),
            ("POST", ["admin", "v1", "repositories"]) => self.create_repository(admin, request),
            ("GET", ["admin", "v1", "repositories", name]) => self.repository_status(name),
            ("POST", ["admin", "v1", "repositories", name, "revisions"]) => {
                self.allocate_revision(admin, name, request)
            }
            ("POST", ["admin", "v1", "repositories", name, "publish"]) => {
                self.publish(admin, name, request)
            }
            ("GET", ["admin", "v1", "repositories", name, "stages", stage]) => {
                self.stage_status(name, stage)
            }
            ("POST", ["admin", "v1", "promotions"]) => self.promote(admin, request),
            ("GET", ["admin", "v1", "promotions", "stages", stage]) => self.list_promotions(stage),
            ("GET", ["admin", "v1", "promotions", id]) => self.promotion_record(id),
            ("POST", ["admin", "v1", "reconciler", "targets", target, "hold"]) => {
                self.hold_testing(admin, target, request)
            }
            _ => Err(reject(404, "not found")),
        }
    }

    /// Creates the first admin token if there is none, and returns it.
    /// The caller writes it somewhere only an administrator can read.
    pub fn bootstrap_admin_token(&self) -> Result<Option<String>, DbError> {
        let token = random_token(32);
        let created = self.db.create_first_admin_token(
            "first admin token, created at start-up",
            &token_hash(&token),
        )?;
        Ok(created.then_some(token))
    }

    fn create_admin_token(
        &self,
        admin: &str,
        request: &mut Request<'_>,
    ) -> Result<Response, Reject> {
        let body = read_json(request)?;
        let name = str_field(&body, "name")?;
        if name.is_empty() || name.len() > 200 || name.chars().any(char::is_control) {
            return Err(reject(400, "\"name\" must be a short description"));
        }
        let class = match body.get("class") {
            None => control::Class::Admin,
            Some(value) => value
                .as_str()
                .and_then(control::Class::parse)
                .ok_or_else(|| reject(400, "\"class\" must be submitter, operator or admin"))?,
        };
        let pools = control::name_list(&body, "pools")?;
        let templates = control::name_list(&body, "templates")?;
        if class == control::Class::Submitter {
            if pools.is_empty() || templates.is_empty() {
                return Err(reject(
                    400,
                    "a submitter's token must name the \"pools\" and \"templates\" it may use",
                ));
            }
        } else if !pools.is_empty() || !templates.is_empty() {
            return Err(reject(
                400,
                "only a submitter's token names \"pools\" and \"templates\"",
            ));
        }
        let token = random_token(32);
        let id = self.db.create_admin_token(
            name,
            &token_hash(&token),
            class.as_str(),
            &pools,
            &templates,
        )?;
        did(
            admin,
            format_args!("created {} token {id}: {name}", class.as_str()),
        );
        Ok(Response::json(
            201,
            Value::object([
                ("token_id", Value::Int(id)),
                // Shown once. Only its hash is kept.
                ("token", Value::from(token)),
            ])
            .to_json(),
        ))
    }

    fn create_worker_token(
        &self,
        admin: &str,
        request: &mut Request<'_>,
    ) -> Result<Response, Reject> {
        let body = read_json(request)?;
        let name = str_field(&body, "name")?;
        let pool = str_field(&body, "pool")?;
        if name.is_empty() || name.len() > 200 || name.chars().any(char::is_control) {
            return Err(reject(400, "\"name\" must be a short description"));
        }
        if !is_label(pool) {
            return Err(reject(400, "\"pool\" must be a short lower-case name"));
        }
        let token = random_token(32);
        let id = self
            .db
            .create_worker_token(name, pool, &token_hash(&token))?;
        did(
            admin,
            format_args!("created worker token {id} for pool {pool}: {name}"),
        );
        Ok(Response::json(
            201,
            Value::object([
                ("token_id", Value::Int(id)),
                // Shown once. Only its hash is kept.
                ("token", Value::from(token)),
            ])
            .to_json(),
        ))
    }

    fn list_workers(&self) -> Result<Response, Reject> {
        let workers = self.db.workers()?;
        Ok(json_ok(Value::object([(
            "workers",
            Value::Array(
                workers
                    .into_iter()
                    .map(|w| {
                        Value::object([
                            ("worker_id", Value::Int(w.id)),
                            ("token_id", Value::Int(w.token_id)),
                            ("token_name", Value::from(w.token_name)),
                            ("pool", Value::from(w.pool)),
                            ("os", Value::from(w.os)),
                            ("arch", Value::from(w.arch)),
                            ("registered_at", Value::from(w.registered_at)),
                            ("last_seen_at", Value::from(w.last_seen_at)),
                            ("draining", Value::Bool(w.draining)),
                            ("replaced", Value::Bool(w.replaced)),
                            ("disconnected", Value::Bool(w.disconnected)),
                            ("silent_seconds", Value::Int(w.silent_seconds)),
                            ("job_id", w.job_id.map_or(Value::Null, Value::Int)),
                        ])
                    })
                    .collect(),
            ),
        )])))
    }

    fn list_stored_files(&self) -> Result<Response, Reject> {
        let files = self.db.stored_files()?;
        let private = self.db.private_stored_files()?;
        Ok(json_ok(Value::object([(
            "files",
            Value::Array(
                files
                    .into_iter()
                    .map(|f| {
                        Value::object([
                            ("private", Value::Bool(private.contains(&f.path))),
                            ("name", Value::from(f.path)),
                            ("size", Value::Int(f.size)),
                            ("sha256", Value::from(f.sha256)),
                        ])
                    })
                    .collect(),
            ),
        )])))
    }

    /// Stores a file under a name, replacing any earlier one. Jobs that
    /// name it read whatever is stored when they run. With the query
    /// `private=true` the file is marked private, and the log of a job
    /// that reads it is never published.
    fn put_stored_file(
        &self,
        admin: &str,
        name: &str,
        request: &mut Request<'_>,
    ) -> Result<Response, Reject> {
        if !is_plain_file_name(name) {
            return Err(reject(400, "the file name must be a plain file name"));
        }
        if request
            .content_length
            .is_some_and(|len| len > self.settings.max_artifact_bytes)
        {
            return Err(reject(413, "the file is too large"));
        }
        let target = self.stored_file_path(name);
        let parent = target
            .parent()
            .ok_or_else(|| reject(400, "bad file name"))?;
        fs::create_dir_all(parent)?;
        let temporary = parent.join(format!(".upload-{}", random_token(8)));
        let (size, digest) =
            match receive_file(&temporary, request.body, self.settings.max_artifact_bytes) {
                Ok(Some(result)) => result,
                Ok(None) => {
                    let _ = fs::remove_file(&temporary);
                    return Err(reject(413, "the file is too large"));
                }
                Err(e) => {
                    let _ = fs::remove_file(&temporary);
                    return Err(Reject(400, format!("the upload did not complete: {e}")));
                }
            };
        if request.content_length.is_some_and(|len| len != size) {
            let _ = fs::remove_file(&temporary);
            return Err(reject(400, "the upload did not complete"));
        }
        fs::rename(&temporary, &target)?;
        let stored = Artifact {
            path: name.to_string(),
            size: size as i64,
            sha256: hex_encode(&digest),
        };
        let private = request.query.split('&').any(|part| part == "private=true");
        self.db.put_stored_file(&stored, private)?;
        did(
            admin,
            format_args!(
                "stored file {name} ({size} bytes, sha256 {}){}",
                stored.sha256,
                if private { ", private" } else { "" }
            ),
        );
        Ok(json_ok(Value::object([
            ("private", Value::Bool(private)),
            ("name", Value::from(name)),
            ("size", Value::Int(stored.size)),
            ("sha256", Value::from(stored.sha256)),
        ])))
    }

    fn submit_job(
        &self,
        caller: &AdminToken,
        request: &mut Request<'_>,
    ) -> Result<Response, Reject> {
        let admin = caller.name.as_str();
        let body = read_json(request)?;
        let pool = str_field(&body, "pool")?;
        let os = str_field(&body, "os")?;
        let arch = str_field(&body, "arch")?;
        if !is_label(pool) || !is_label(os) || !is_label(arch) {
            return Err(reject(
                400,
                "\"pool\", \"os\" and \"arch\" must be short lower-case names",
            ));
        }
        let description = body
            .get("description")
            .ok_or_else(|| reject(400, "\"description\" is required"))?;
        let id = self.submit_description(
            pool,
            os,
            arch,
            description,
            &JobOrigin {
                submitted_by: Some(caller.id),
                ..JobOrigin::default()
            },
        )?;
        did(
            admin,
            format_args!("submitted job {id}: pool {pool}, {os}/{arch}"),
        );
        Ok(Response::json(
            201,
            Value::object([("job_id", Value::Int(id))]).to_json(),
        ))
    }

    /// Checks a job description and queues it. The reconciler queues
    /// its jobs through this too.
    ///
    /// A repository among the job's `repositories` parameter that has
    /// no key is one of this coordinator's own, and is given its key
    /// here: whoever writes a job description names the repository the
    /// job installs its tools from by its address alone.
    fn submit_description(
        &self,
        pool: &str,
        os: &str,
        arch: &str,
        description: &Value,
        origin: &JobOrigin,
    ) -> Result<i64, Reject> {
        let key = self
            .signing_key
            .as_ref()
            .map(|key| key.public_key_armored());
        let description = &with_repository_keys(description, key.as_deref());
        let parsed = self.check_description(description)?;
        let summary = publish::job_summary(&parsed, &self.db.private_stored_files()?).to_json();
        Ok(self
            .db
            .submit_job(pool, os, arch, &description.to_json(), &summary, origin)?)
    }

    /// Checks that a job description is one that could run.
    fn check_description(&self, description: &Value) -> Result<JobDescription, Reject> {
        let description = description.to_json();
        let parsed = JobDescription::parse(&description)
            .map_err(|e| Reject(400, format!("job description: {e}")))?;
        if parsed.has_local_inputs() {
            // A file:// input would make a worker read whatever path the
            // submitter names from its own disk.
            return Err(reject(
                400,
                "job description: files must come from http://, https:// or stored: URLs",
            ));
        }
        // A job that names a file nobody has stored could never run.
        for name in parsed.stored_files() {
            if self.db.stored_file(name)?.is_none() {
                return Err(Reject(
                    400,
                    format!("job description: there is no stored file named {name:?}"),
                ));
            }
        }
        for hash in parsed.archived_sources() {
            if !self.is_archived(hash)? {
                return Err(Reject(
                    400,
                    format!("job description: the source archive holds no tarball {hash}"),
                ));
            }
        }
        Ok(parsed)
    }

    fn job_status(&self, job_id: i64) -> Result<Response, Reject> {
        let job = self
            .db
            .job_status(job_id)?
            .ok_or_else(|| reject(404, "no such job"))?;
        let optional = |value: Option<String>| value.map(Value::String).unwrap_or(Value::Null);
        Ok(json_ok(Value::object([
            ("job_id", Value::Int(job.id)),
            ("pool", Value::from(job.pool)),
            ("os", Value::from(job.os)),
            ("arch", Value::from(job.arch)),
            ("state", Value::from(job.state)),
            ("outcome", optional(job.outcome)),
            (
                "exit_code",
                job.exit_code.map(Value::Int).unwrap_or(Value::Null),
            ),
            ("message", Value::from(job.message)),
            ("image_id", Value::from(job.image_id)),
            ("attempt", Value::Int(job.attempt)),
            (
                "infrastructure_failures",
                Value::Int(job.infrastructure_failures),
            ),
            ("cancel_requested", Value::Bool(job.cancel_requested)),
            ("log_bytes", Value::Int(job.log_bytes)),
            ("created_at", Value::from(job.created_at)),
            ("started_at", optional(job.started_at)),
            ("finished_at", optional(job.finished_at)),
            (
                "submitted_by",
                job.origin.submitted_by.map_or(Value::Null, Value::Int),
            ),
            ("submitted_by_name", optional(job.submitted_by_name)),
            ("template", Value::from(job.origin.template)),
            (
                "rerun_of",
                job.origin.rerun_of.map_or(Value::Null, Value::Int),
            ),
            ("by_reconciler", Value::Bool(job.origin.by_reconciler)),
            (
                "artifacts",
                Value::Array(
                    job.artifacts
                        .into_iter()
                        .map(|a| {
                            Value::object([
                                ("path", Value::from(a.path)),
                                ("size", Value::Int(a.size)),
                                ("sha256", Value::from(a.sha256)),
                            ])
                        })
                        .collect(),
                ),
            ),
        ])))
    }

    fn cancel_job(&self, admin: &str, job_id: i64) -> Result<Response, Reject> {
        if !self.db.cancel_job(job_id)? {
            return Err(reject(404, "no such job"));
        }
        did(
            admin,
            format_args!("requested cancellation of job {job_id}"),
        );
        self.job_status(job_id)
    }

    /// The log of the job's latest attempt, up to what has been stored.
    fn job_log(&self, job_id: i64) -> Result<Response, Reject> {
        let job = self
            .db
            .job_status(job_id)?
            .ok_or_else(|| reject(404, "no such job"))?;
        if job.log_bytes == 0 {
            return Ok(Response::text(200, Vec::new()));
        }
        let file = File::open(self.log_path(job_id, job.attempt))?;
        Ok(Response::file(
            "text/plain; charset=utf-8",
            file,
            job.log_bytes as u64,
        ))
    }

    fn job_artifact(&self, job_id: i64, path: &str) -> Result<Response, Reject> {
        if !is_safe_artifact_path(path) {
            return Err(reject(404, "no such artifact"));
        }
        let job = self
            .db
            .job_status(job_id)?
            .ok_or_else(|| reject(404, "no such job"))?;
        // Only what the database lists is served, at the size recorded.
        let artifact = job
            .artifacts
            .iter()
            .find(|a| a.path == path)
            .ok_or_else(|| reject(404, "no such artifact"))?;
        let file = File::open(self.artifact_dir(job_id, job.attempt).join(path))?;
        Ok(Response::file(
            "application/octet-stream",
            file,
            artifact.size as u64,
        ))
    }

    // -----------------------------------------------------------------
    // Storage layout
    // -----------------------------------------------------------------

    fn stored_file_path(&self, name: &str) -> PathBuf {
        self.settings.data_dir.join("files").join(name)
    }

    fn attempt_dir(&self, job_id: i64, attempt: i64) -> PathBuf {
        self.settings
            .data_dir
            .join("jobs")
            .join(job_id.to_string())
            .join(attempt.to_string())
    }

    fn log_path(&self, job_id: i64, attempt: i64) -> PathBuf {
        self.attempt_dir(job_id, attempt).join("log.txt")
    }

    fn artifact_dir(&self, job_id: i64, attempt: i64) -> PathBuf {
        self.attempt_dir(job_id, attempt).join("artifacts")
    }
}

/// Adds a chunk of log that the worker says starts at `offset`, when
/// `stored` bytes are already recorded. Returns the new recorded length.
///
/// - A chunk that starts where the log ends is appended.
/// - A chunk that overlaps what is stored was sent before; only the new
///   part, if any, is appended.
/// - A chunk that starts past the end means a Report was lost. Nothing is
///   stored, and the unchanged length tells the worker where to resume.
fn append_log(path: &Path, stored: u64, offset: u64, chunk: &[u8]) -> io::Result<u64> {
    if offset > stored {
        return Ok(stored);
    }
    let already = (stored - offset).min(chunk.len() as u64) as usize;
    let fresh = &chunk[already..];
    if fresh.is_empty() {
        return Ok(stored);
    }
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let mut file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(path)?;
    // If an earlier Report wrote to the file but its transaction did not
    // commit, the file is longer than the recorded length. The recorded
    // length is the truth.
    file.set_len(stored)?;
    file.seek(SeekFrom::Start(stored))?;
    file.write_all(fresh)?;
    file.flush()?;
    Ok(stored + fresh.len() as u64)
}

/// Streams a request body to a file, hashing it on the way. Returns
/// `None` if it is larger than `limit`.
fn receive_file(
    path: &Path,
    body: &mut dyn Read,
    limit: u64,
) -> io::Result<Option<(u64, [u8; 32])>> {
    let mut file = File::create(path)?;
    let mut hash = Sha256::new();
    let mut size = 0u64;
    let mut buffer = vec![0u8; 64 * 1024];
    loop {
        let n = match body.read(&mut buffer) {
            Ok(0) => break,
            Ok(n) => n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        };
        size += n as u64;
        if size > limit {
            return Ok(None);
        }
        hash.update(&buffer[..n]);
        file.write_all(&buffer[..n])?;
    }
    file.sync_all()?;
    Ok(Some((size, hash.finish())))
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_job_is_given_the_key_of_a_repository_that_names_none() {
        let description = ci_json::parse(
            r#"{"image": "x", "parameters": {"repositories": [
                {"url": "http://repo.example/ours"},
                {"url": "http://repo.example/theirs", "key": "their key"}], "other": 1}}"#,
        )
        .unwrap();
        let keyed = super::with_repository_keys(&description, Some("our key"));
        let repositories = keyed
            .get("parameters")
            .and_then(|parameters| parameters.get("repositories"))
            .and_then(Value::as_array)
            .unwrap();
        let key = |index: usize| repositories[index].get("key").and_then(Value::as_str);
        assert_eq!((key(0), key(1)), (Some("our key"), Some("their key")));
        assert_eq!(keyed.get("image"), description.get("image"));
        // Without a key to give, or without repositories, nothing changes.
        assert_eq!(
            super::with_repository_keys(&description, None).to_json(),
            description.to_json()
        );
        let plain = ci_json::parse(r#"{"image": "x", "parameters": {"a": 1}}"#).unwrap();
        assert_eq!(
            super::with_repository_keys(&plain, Some("our key")).to_json(),
            plain.to_json()
        );
    }

    use super::*;

    fn scratch(name: &str) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("ci_coordinator_{}_{}", name, std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn log_chunks_are_appended_once() {
        let path = scratch("log").join("deep/log.txt");
        // In order.
        assert_eq!(append_log(&path, 0, 0, b"hello ").unwrap(), 6);
        assert_eq!(append_log(&path, 6, 6, b"world").unwrap(), 11);
        // The same chunk again: nothing changes.
        assert_eq!(append_log(&path, 11, 6, b"world").unwrap(), 11);
        // A chunk that overlaps: only the new part is added.
        assert_eq!(append_log(&path, 11, 9, b"ld, again").unwrap(), 18);
        // A chunk from the future: refused, length unchanged.
        assert_eq!(append_log(&path, 18, 30, b"lost").unwrap(), 18);
        // An empty chunk is a heartbeat.
        assert_eq!(append_log(&path, 18, 18, b"").unwrap(), 18);
        assert_eq!(fs::read(&path).unwrap(), b"hello world, again");
    }

    #[test]
    fn log_file_longer_than_recorded_is_cut_back() {
        let path = scratch("log_cut").join("log.txt");
        fs::write(&path, b"committed|uncommitted tail").unwrap();
        assert_eq!(append_log(&path, 10, 10, b"next").unwrap(), 14);
        assert_eq!(fs::read(&path).unwrap(), b"committed|next");
    }

    #[test]
    fn received_files_are_hashed_and_limited() {
        let dir = scratch("receive");
        let (size, digest) = receive_file(&dir.join("a"), &mut &b"abc"[..], 10)
            .unwrap()
            .unwrap();
        assert_eq!(size, 3);
        assert_eq!(
            hex_encode(&digest),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        assert!(receive_file(&dir.join("b"), &mut &b"0123456789x"[..], 10)
            .unwrap()
            .is_none());
        assert!(receive_file(&dir.join("c"), &mut &b"0123456789"[..], 10)
            .unwrap()
            .is_some());
    }

    #[test]
    fn labels() {
        for good in ["release", "pull-request", "linux", "amd64", "arm_64"] {
            assert!(is_label(good), "{good}");
        }
        for bad in ["", "Release", "a b", "a/b", "a.b", "é", &"x".repeat(65)] {
            assert!(!is_label(bad), "{bad:?}");
        }
    }

    #[test]
    fn token_hashes_are_sha256_hex() {
        assert_eq!(
            token_hash("abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }
}
