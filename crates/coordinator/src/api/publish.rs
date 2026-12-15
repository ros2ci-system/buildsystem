// Copyright 2026 The ros2ci authors
// SPDX-License-Identifier: Apache-2.0

//! Publishing outward: the coordinator writes what a visitor may see to
//! object storage, and a static site reads it from there. No visitor's
//! request reaches the coordinator.
//!
//! What is written, below the bucket or folder the coordinator is given:
//!
//! - `data/heartbeat.json`: written at the end of every step, so that a
//!   reader can tell a quiet system from a stopped one.
//! - `data/overview.json`, `data/jobs.json`, `data/workers.json`,
//!   `data/health.json`, `data/health-month.json` and
//!   `data/distributions/<name>.json`: written when they change.
//! - `data/ci.json`, `data/ci/runs/<id>.json`, `data/ci/changes/<id>.json`:
//!   CI's overview, its latest runs and the changes they tested.
//! - `data/tools.json`: the build system's tools, each with its build
//!   on every target of every distribution.
//! - `data/machines/<name>/day.json` and `.../month.json`: the history
//!   of the machine of each worker, written every few minutes and every
//!   hour.
//! - `data/jobs/<id>.json`: one record for each job that has started.
//! - `logs/<id>/<attempt>/<n>.txt`: the job's log in pieces of
//!   [`LOG_SEGMENT`] bytes. A full piece never changes; the last one is
//!   written again as the log grows.
//!
//! Every document says when it was written. The files of the site itself
//! are stored once, when the coordinator starts.

use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use ci_crypto::sha256;
use ci_json::Value;
use ci_protocol::job::{JobDescription, JobKind};
use ci_s3::{Client, Utc};

use super::health::ShownWorker;
use super::Coordinator;
use crate::db::{ListedJob, PublishedJob, UnpublishedJob};

/// The size of a piece of a published log.
pub const LOG_SEGMENT: u64 = 128 * 1024;

/// How many jobs are read and published at a time.
const BATCH: i64 = 500;

/// How many objects are stored at once.
const UPLOADS: usize = 8;

/// How many jobs of each state the list of jobs holds.
const LISTED_RUNNING: i64 = 500;
const LISTED_QUEUED: i64 = 100;
const LISTED_FINISHED: i64 = 200;

/// How long readers and caches may keep a copy of something.
const CACHE_CHANGING: &str = "max-age=5";
const CACHE_SETTLED: &str = "max-age=300";
const CACHE_FOREVER: &str = "max-age=31536000, immutable";
const CACHE_SITE: &str = "max-age=60";
const CACHE_HISTORY: &str = "max-age=60";

/// How many machines have their history published in one step, so that
/// a step after a start does not take long.
const MACHINES_A_STEP: usize = 20;

const JSON: &str = "application/json";
const TEXT: &str = "text/plain; charset=utf-8";

pub struct Publisher {
    client: Client,
    /// The hash of each document as it was last stored, so that one that
    /// has not changed is not stored again.
    stored: Mutex<HashMap<String, [u8; 32]>>,
    /// How often a step is taken. A step that finds many jobs to publish
    /// stops reading more after this long, to bring the documents up to
    /// date before it goes on.
    pub interval: Duration,
    /// How often the history of each machine is published.
    pub machine_interval: Duration,
    /// For each machine: when its day was last published, and the hour
    /// its month was last published up to.
    machines: Mutex<HashMap<String, (Instant, i64)>>,
}

/// What a step did.
#[derive(Debug, Default, Clone, Copy)]
pub struct Done {
    pub objects: usize,
    pub bytes: usize,
    pub jobs: usize,
    /// Jobs still to publish when the step ended.
    pub waiting: i64,
}

impl Publisher {
    pub fn new(client: Client, interval: Duration, machine_interval: Duration) -> Publisher {
        Publisher {
            client,
            stored: Mutex::new(HashMap::new()),
            interval,
            machine_interval,
            machines: Mutex::new(HashMap::new()),
        }
    }

    /// The store, for what is not a document.
    pub(super) fn client(&self) -> &Client {
        &self.client
    }

    /// Stores a document of history, with the time it is written.
    fn history(&self, key: &str, mut value: Value, done: &mut Done) -> Result<(), String> {
        stamp(&mut value);
        let body = value.to_json();
        self.client.put(key, JSON, CACHE_HISTORY, body.as_bytes())?;
        done.objects += 1;
        done.bytes += body.len();
        Ok(())
    }

    /// Stores a document if it differs from what was stored last,
    /// adding the time it is written.
    fn document(&self, key: &str, mut value: Value, done: &mut Done) -> Result<(), String> {
        let hash = sha256(value.to_json().as_bytes());
        let unchanged = self
            .stored
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(key)
            == Some(&hash);
        if unchanged {
            return Ok(());
        }
        stamp(&mut value);
        let body = value.to_json();
        self.client
            .put(key, JSON, CACHE_CHANGING, body.as_bytes())?;
        done.objects += 1;
        done.bytes += body.len();
        self.stored
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(key.to_string(), hash);
        Ok(())
    }
}

/// Puts the time of writing at the front of a document.
fn stamp(value: &mut Value) {
    if let Value::Object(members) = value {
        members.insert(0, ("written_at".to_string(), Value::from(Utc::now().iso())));
    }
}

fn optional(value: &Option<String>) -> Value {
    value.as_deref().map_or(Value::Null, Value::from)
}

/// The short summary of a job description that lists and job pages
/// show: what kind of job it is, the start of its command, and those of
/// its parameters that are single short values. `private` lists the
/// stored files that are marked private; the log of a job that reads
/// one is not published.
pub fn job_summary(description: &JobDescription, private: &[String]) -> Value {
    const MAX_ARGUMENTS: usize = 6;
    const MAX_PARAMETERS: usize = 24;
    const MAX_TEXT: usize = 200;
    let short = |text: &str| -> String {
        match text.char_indices().nth(MAX_TEXT) {
            Some((end, _)) => format!("{}…", &text[..end]),
            None => text.to_string(),
        }
    };
    let parameters: Vec<(String, Value)> = description
        .parameters
        .as_object()
        .unwrap_or(&[])
        .iter()
        .filter_map(|(name, value)| match value {
            Value::String(text) if text.chars().count() <= MAX_TEXT => {
                Some((name.clone(), Value::from(text.as_str())))
            }
            Value::Int(_) | Value::Float(_) | Value::Bool(_) => Some((name.clone(), value.clone())),
            _ => None,
        })
        .take(MAX_PARAMETERS)
        .collect();
    Value::object([
        (
            "kind",
            Value::from(match description.kind {
                JobKind::Run => "run",
                JobKind::ImageBuild => "image_build",
            }),
        ),
        (
            "command",
            Value::strings(
                description
                    .command
                    .iter()
                    .take(MAX_ARGUMENTS)
                    .map(|argument| short(argument)),
            ),
        ),
        ("parameters", Value::Object(parameters)),
        (
            "private",
            Value::Bool(
                description
                    .stored_files()
                    .iter()
                    .any(|name| private.iter().any(|p| p == name)),
            ),
        ),
    ])
}

fn listed(job: &ListedJob) -> Value {
    Value::object([
        ("job_id", Value::Int(job.id)),
        ("pool", Value::from(job.pool.as_str())),
        ("os", Value::from(job.os.as_str())),
        ("arch", Value::from(job.arch.as_str())),
        ("state", Value::from(job.state.as_str())),
        ("outcome", optional(&job.outcome)),
        ("attempt", Value::Int(job.attempt)),
        ("created_at", Value::from(job.created_at.as_str())),
        ("started_at", optional(&job.started_at)),
        ("finished_at", optional(&job.finished_at)),
        ("worker", optional(&job.worker)),
        (
            "summary",
            ci_json::parse(&job.summary).unwrap_or(Value::Null),
        ),
    ])
}

/// The content type of a file of the site, by its name.
pub(super) fn content_type(name: &str) -> &'static str {
    match name.rsplit_once('.').map_or("", |(_, extension)| extension) {
        "html" => "text/html; charset=utf-8",
        "css" => "text/css; charset=utf-8",
        "js" => "text/javascript; charset=utf-8",
        "json" => JSON,
        "svg" => "image/svg+xml",
        "png" => "image/png",
        "ico" => "image/x-icon",
        "txt" => TEXT,
        "xml" => "application/xml",
        "gif" => "image/gif",
        "jpg" | "jpeg" => "image/jpeg",
        "woff" => "font/woff",
        "woff2" => "font/woff2",
        "ttf" => "font/ttf",
        _ => "application/octet-stream",
    }
}

/// The files below a directory, as paths relative to it with `/`
/// between the parts.
pub(super) fn files_below(
    directory: &Path,
    prefix: &str,
    found: &mut Vec<String>,
) -> io::Result<()> {
    let mut entries: Vec<_> = std::fs::read_dir(directory)?.collect::<Result<_, _>>()?;
    entries.sort_by_key(|entry| entry.file_name());
    for entry in entries {
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with('.') {
            continue;
        }
        let relative = format!("{prefix}{name}");
        if entry.file_type()?.is_dir() {
            files_below(&entry.path(), &format!("{relative}/"), found)?;
        } else {
            found.push(relative);
        }
    }
    Ok(())
}

impl Coordinator {
    /// Stores the files of the site. They may not be named like what
    /// the coordinator itself writes.
    pub fn publish_site(&self, directory: &Path) -> Result<usize, String> {
        let Some(publisher) = &self.publisher else {
            return Ok(0);
        };
        let mut names = Vec::new();
        files_below(directory, "", &mut names)
            .map_err(|e| format!("cannot read {}: {e}", directory.display()))?;
        if !names.iter().any(|name| name == "index.html") {
            return Err(format!("{} has no index.html", directory.display()));
        }
        for name in &names {
            if ["data/", "logs/", "repos/"]
                .iter()
                .any(|own| name.starts_with(own))
            {
                return Err(format!(
                    "{}: the site may not have files below data/, logs/ or repos/, \
                     which the coordinator writes",
                    directory.join(name).display()
                ));
            }
            let path = directory.join(name);
            let body =
                std::fs::read(&path).map_err(|e| format!("cannot read {}: {e}", path.display()))?;
            publisher
                .client
                .put(name, content_type(name), CACHE_SITE, &body)?;
        }
        Ok(names.len())
    }

    /// Publishes what has changed since the last step.
    pub fn publish_step(&self) -> Result<Done, String> {
        let Some(publisher) = &self.publisher else {
            return Ok(Done::default());
        };
        let err = |e: ci_postgres::Error| e.to_string();
        let started = Instant::now();
        let mut done = Done::default();

        // Job records come before the lists that link to them.
        loop {
            let jobs = self.db.unpublished_jobs(BATCH).map_err(err)?;
            let read = jobs.len();
            let (published, failure) = self.publish_jobs(publisher, &jobs, &mut done);
            self.db.jobs_published(&published).map_err(err)?;
            if let Some(message) = failure {
                return Err(message);
            }
            if (read as i64) < BATCH || started.elapsed() >= publisher.interval {
                break;
            }
        }
        done.waiting = self.db.unpublished_job_count().map_err(err)?;
        self.health
            .publish_waiting
            .store(done.waiting, std::sync::atomic::Ordering::Relaxed);

        let counts = self.db.job_counts().map_err(err)?;
        let lists = [
            ("running", LISTED_RUNNING),
            ("queued", LISTED_QUEUED),
            ("finished", LISTED_FINISHED),
        ]
        .map(|(state, limit)| {
            self.db
                .listed_jobs(state, limit)
                .map(|jobs| (state, Value::Array(jobs.iter().map(listed).collect())))
        });
        let mut jobs = vec![
            ("queued_count", Value::Int(counts.queued)),
            ("running_count", Value::Int(counts.running)),
            ("finished_last_day", Value::Int(counts.finished_last_day)),
        ];
        for list in lists {
            jobs.push(list.map_err(err)?);
        }
        publisher.document("data/jobs.json", Value::object(jobs), &mut done)?;

        let mut online = 0;
        let mut silent = 0;
        let mut draining = 0;
        let mut workers = Vec::new();
        let all = self.db.workers().map_err(err)?;
        let shown = self.shown_workers(&all);
        for one in &shown {
            match one.state {
                "silent" => silent += 1,
                "disconnected" => {}
                "draining" => {
                    online += 1;
                    draining += 1;
                }
                _ => online += 1,
            }
            let worker = one.worker;
            workers.push(Value::object([
                ("worker_id", Value::Int(worker.id)),
                ("name", Value::from(worker.token_name.as_str())),
                ("pool", Value::from(worker.pool.as_str())),
                ("os", Value::from(worker.os.as_str())),
                ("arch", Value::from(worker.arch.as_str())),
                ("state", Value::from(one.state)),
                ("job_id", worker.job_id.map_or(Value::Null, Value::Int)),
                ("registered_at", Value::from(worker.registered_at.as_str())),
                ("last_seen_at", Value::from(worker.last_seen_at.as_str())),
                ("health", one.health.clone().unwrap_or(Value::Null)),
                (
                    "problems",
                    Value::strings(one.problems.iter().map(|(_, text)| text)),
                ),
                ("machine", Value::from(one.machine.as_str())),
            ]));
        }
        publisher.document(
            "data/workers.json",
            Value::object([
                (
                    "silent_after_seconds",
                    Value::Int(self.worker_silent_seconds()),
                ),
                ("workers", Value::Array(workers)),
                (
                    "paused_pools",
                    Value::Array(
                        self.db
                            .paused_pools()
                            .map_err(err)?
                            .into_iter()
                            .map(|(pool, by, at)| {
                                Value::object([
                                    ("pool", Value::from(pool)),
                                    ("by", Value::from(by)),
                                    ("at", Value::from(at)),
                                ])
                            })
                            .collect(),
                    ),
                ),
            ]),
            &mut done,
        )?;

        // Where the controls of the site send their calls, and who did
        // what through them.
        publisher.document(
            "data/site.json",
            Value::object([(
                "api_url",
                self.settings
                    .api_url
                    .as_deref()
                    .map_or(Value::Null, Value::from),
            )]),
            &mut done,
        )?;
        // Which packages have documentation, and where it is read.
        publisher.document("data/docs.json", self.docs_document()?, &mut done)?;
        publisher.document(
            "data/calls.json",
            Value::object([(
                "calls",
                Value::Array(
                    self.db
                        .admin_actions(100)
                        .map_err(err)?
                        .into_iter()
                        .map(|call| {
                            Value::object([
                                ("at", Value::from(call.at)),
                                ("token", Value::from(call.token_name)),
                                ("class", Value::from(call.class)),
                                ("action", Value::from(call.action)),
                            ])
                        })
                        .collect(),
                ),
            )]),
            &mut done,
        )?;

        let waiting = self.db.waiting_jobs().map_err(err)?;
        let problems = self.problems(&shown, &waiting);
        let problem_count = problems.len() as i64;
        publisher.document(
            "data/health.json",
            self.health_document(&problems),
            &mut done,
        )?;

        publisher.document(
            "data/health-month.json",
            self.health_hours_document(),
            &mut done,
        )?;
        self.publish_machines(publisher, &shown, &mut done)?;

        let mut distributions = Vec::new();
        // The tools are part of the build system and not of a
        // distribution: what the reconciler holds for them is published
        // as a document of its own, each tool with its build on every
        // target of the tools.
        let mut tools: BTreeMap<String, Vec<Value>> = BTreeMap::new();
        let mut tools_summary = Value::Null;
        for (name, summary, mut whole) in self.distribution_documents()? {
            let targets: Vec<Value> = whole
                .get("targets")
                .and_then(Value::as_array)
                .unwrap_or_default()
                .iter()
                .map(|target| target.get("name").cloned().unwrap_or(Value::Null))
                .collect();
            if let Value::Object(fields) = &mut whole {
                if let Some(at) = fields.iter().position(|(key, _)| key == "tools") {
                    let (_, listed) = fields.remove(at);
                    for tool in listed.as_array().unwrap_or_default() {
                        let [Value::String(tool), Value::Array(entries)] =
                            tool.as_array().unwrap_or_default()
                        else {
                            continue;
                        };
                        for (target, entry) in targets.iter().zip(entries) {
                            if !entry.is_null() {
                                tools
                                    .entry(tool.clone())
                                    .or_default()
                                    .push(Value::Array(vec![
                                        Value::from(name.as_str()),
                                        target.clone(),
                                        entry.clone(),
                                    ]));
                            }
                        }
                    }
                }
            }
            if name == super::archive::TOOLS_ARCHIVE {
                tools_summary = summary;
                continue;
            }
            publisher.document(&format!("data/distributions/{name}.json"), whole, &mut done)?;
            distributions.push(summary);
        }
        publisher.document(
            "data/tools.json",
            Value::object([
                // The tools' settings as a distribution's are shown:
                // their targets, intake and main. Null without any.
                ("unit", tools_summary),
                (
                    "tools",
                    Value::Array(
                        tools
                            .into_iter()
                            .map(|(tool, builds)| {
                                Value::Array(vec![Value::from(tool), Value::Array(builds)])
                            })
                            .collect(),
                    ),
                ),
            ]),
            &mut done,
        )?;
        // CI: its overview, its latest runs and the changes they tested.
        let mut ci_running = 0;
        let ci = self.ci_documents()?;
        let ci_configured = !ci.is_empty();
        for (key, document) in ci {
            if key == "data/ci.json" {
                ci_running = document
                    .get("runs")
                    .and_then(Value::as_array)
                    .unwrap_or_default()
                    .iter()
                    .filter(|run| run.get("state").and_then(Value::as_str) == Some("running"))
                    .count() as i64;
            }
            publisher.document(&key, document, &mut done)?;
        }
        publisher.document(
            "data/overview.json",
            Value::object([
                (
                    "jobs",
                    Value::object([
                        ("queued", Value::Int(counts.queued)),
                        ("running", Value::Int(counts.running)),
                        ("finished_last_day", Value::Int(counts.finished_last_day)),
                        ("oldest_queued_at", optional(&counts.oldest_queued_at)),
                    ]),
                ),
                (
                    "workers",
                    Value::object([
                        ("online", Value::Int(online)),
                        ("silent", Value::Int(silent)),
                        ("draining", Value::Int(draining)),
                    ]),
                ),
                ("problems", Value::Int(problem_count)),
                ("distributions", Value::Array(distributions)),
                // Null where CI has no settings.
                (
                    "ci",
                    match ci_configured {
                        true => Value::object([("running", Value::Int(ci_running))]),
                        false => Value::Null,
                    },
                ),
            ]),
            &mut done,
        )?;

        // Last, so that a heartbeat means a whole step was published.
        let mut heartbeat = Value::object([
            (
                "interval_seconds",
                Value::Int(publisher.interval.as_secs() as i64),
            ),
            ("jobs_waiting", Value::Int(done.waiting)),
        ]);
        stamp(&mut heartbeat);
        let body = heartbeat.to_json();
        publisher
            .client
            .put("data/heartbeat.json", JSON, CACHE_CHANGING, body.as_bytes())?;
        done.objects += 1;
        done.bytes += body.len();
        Ok(done)
    }

    /// Publishes the history of the machines whose turn it is: the day
    /// every [`Publisher::machine_interval`], and the 30 days when an
    /// hour has been added.
    fn publish_machines(
        &self,
        publisher: &Publisher,
        shown: &[ShownWorker<'_>],
        done: &mut Done,
    ) -> Result<(), String> {
        let err = |e: ci_postgres::Error| e.to_string();
        let hour = self.machine_hour_done();
        let now = Instant::now();
        let mut published = 0;
        for one in shown {
            if published >= MACHINES_A_STEP {
                break;
            }
            let before = publisher
                .machines
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&one.machine)
                .copied();
            let day_due = before.is_none_or(|(at, _)| now >= at + publisher.machine_interval);
            let month_due = before.is_none_or(|(_, up_to)| up_to < hour);
            if !day_due && !month_due {
                continue;
            }
            let worker = one.worker;
            let about = |history: Value| {
                let mut members = vec![
                    ("machine".to_string(), Value::from(one.machine.as_str())),
                    ("name".to_string(), Value::from(worker.token_name.as_str())),
                    ("pool".to_string(), Value::from(worker.pool.as_str())),
                    ("os".to_string(), Value::from(worker.os.as_str())),
                    ("arch".to_string(), Value::from(worker.arch.as_str())),
                ];
                if let Value::Object(history) = history {
                    members.extend(history);
                }
                Value::Object(members)
            };
            let folder = format!("data/machines/{}", one.machine);
            let mut day_at = before.map(|(at, _)| at);
            if day_due {
                let rows = self.db.machine_samples(&one.machine).map_err(err)?;
                publisher.history(
                    &format!("{folder}/day.json"),
                    about(super::health::machine_history(
                        self.health.interval.as_secs() as i64,
                        &rows,
                    )),
                    done,
                )?;
                // Machines first seen together are spread over the
                // interval from then on, by their names.
                let spread = if before.is_none() {
                    let part = u64::from_str_radix(&one.machine[..4], 16).unwrap_or(0);
                    publisher.machine_interval.mul_f64(part as f64 / 65536.0)
                } else {
                    Duration::ZERO
                };
                day_at = Some(now.checked_sub(spread).unwrap_or(now));
            }
            if month_due {
                let rows = self.db.machine_hours(&one.machine).map_err(err)?;
                publisher.history(
                    &format!("{folder}/month.json"),
                    about(super::health::machine_history(3600, &rows)),
                    done,
                )?;
            }
            publisher
                .machines
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(one.machine.clone(), (day_at.unwrap_or(now), hour));
            published += 1;
        }
        Ok(())
    }

    /// Publishes jobs, several at once. Returns those that were
    /// published and the first failure, if any.
    fn publish_jobs(
        &self,
        publisher: &Publisher,
        jobs: &[UnpublishedJob],
        done: &mut Done,
    ) -> (Vec<PublishedJob>, Option<String>) {
        if jobs.is_empty() {
            return (Vec::new(), None);
        }
        let private = match self.db.private_stored_files() {
            Ok(private) => private,
            Err(e) => return (Vec::new(), Some(e.to_string())),
        };
        let next = AtomicUsize::new(0);
        let results = Mutex::new((Vec::new(), None, Done::default()));
        std::thread::scope(|scope| {
            for _ in 0..UPLOADS.min(jobs.len()) {
                scope.spawn(|| {
                    while let Some(job) = jobs.get(next.fetch_add(1, Ordering::Relaxed)) {
                        let mut mine = Done::default();
                        let result = self.publish_job(publisher, job, &private, &mut mine);
                        let mut results = results.lock().unwrap_or_else(|e| e.into_inner());
                        results.2.objects += mine.objects;
                        results.2.bytes += mine.bytes;
                        match result {
                            Ok(published) => results.0.push(published),
                            Err(message) => {
                                results.1.get_or_insert(message);
                            }
                        }
                    }
                });
            }
        });
        let (published, failure, stored) = results.into_inner().unwrap_or_else(|e| e.into_inner());
        done.objects += stored.objects;
        done.bytes += stored.bytes;
        done.jobs += published.len();
        (published, failure)
    }

    /// Publishes one job: the part of its log that is new, then its
    /// record.
    fn publish_job(
        &self,
        publisher: &Publisher,
        job: &UnpublishedJob,
        private: &[String],
        done: &mut Done,
    ) -> Result<PublishedJob, String> {
        let status = &job.status;
        // A job from before summaries were kept gets one now.
        let (summary, new_summary) = match job.summary.as_str() {
            "" => {
                let summary = JobDescription::parse(&job.description)
                    .map(|description| job_summary(&description, private))
                    .unwrap_or_else(|_| Value::object([("kind", Value::from("unknown"))]));
                let text = summary.to_json();
                (summary, Some(text))
            }
            text => (ci_json::parse(text).unwrap_or(Value::Null), None),
        };
        let withheld = summary.get("private").and_then(Value::as_bool) == Some(true);

        let total = status.log_bytes.max(0) as u64;
        let mut log_bytes = total;
        if !withheld && total > 0 {
            let from = if job.published_attempt == status.attempt {
                (job.published_log_bytes.max(0) as u64).min(total)
            } else {
                0
            };
            match File::open(self.log_path(status.id, status.attempt)) {
                Ok(mut file) => {
                    let mut segment = from / LOG_SEGMENT;
                    let mut buffer = vec![0u8; LOG_SEGMENT as usize];
                    while segment * LOG_SEGMENT < total && from < total {
                        let start = segment * LOG_SEGMENT;
                        let length = (total - start).min(LOG_SEGMENT) as usize;
                        file.seek(SeekFrom::Start(start))
                            .and_then(|_| file.read_exact(&mut buffer[..length]))
                            .map_err(|e| format!("job {}: reading its log: {e}", status.id))?;
                        publisher.client.put(
                            &format!("logs/{}/{}/{segment}.txt", status.id, status.attempt),
                            TEXT,
                            if length as u64 == LOG_SEGMENT {
                                CACHE_FOREVER
                            } else {
                                CACHE_CHANGING
                            },
                            &buffer[..length],
                        )?;
                        done.objects += 1;
                        done.bytes += length;
                        segment += 1;
                    }
                }
                // A log that is gone cannot be published; the record
                // says so by holding no log.
                Err(e) if e.kind() == io::ErrorKind::NotFound => log_bytes = 0,
                Err(e) => return Err(format!("job {}: opening its log: {e}", status.id)),
            }
        }

        let mut record = Value::object([
            ("job_id", Value::Int(status.id)),
            ("pool", Value::from(status.pool.as_str())),
            ("os", Value::from(status.os.as_str())),
            ("arch", Value::from(status.arch.as_str())),
            ("state", Value::from(status.state.as_str())),
            ("outcome", optional(&status.outcome)),
            (
                "exit_code",
                status.exit_code.map_or(Value::Null, Value::Int),
            ),
            ("message", Value::from(status.message.as_str())),
            ("image_id", Value::from(status.image_id.as_str())),
            ("attempt", Value::Int(status.attempt)),
            (
                "infrastructure_failures",
                Value::Int(status.infrastructure_failures),
            ),
            ("cancel_requested", Value::Bool(status.cancel_requested)),
            ("created_at", Value::from(status.created_at.as_str())),
            ("started_at", optional(&status.started_at)),
            ("finished_at", optional(&status.finished_at)),
            ("worker", optional(&job.worker)),
            (
                "submitted_by",
                status.origin.submitted_by.map_or(Value::Null, Value::Int),
            ),
            ("submitted_by_name", optional(&status.submitted_by_name)),
            ("template", Value::from(status.origin.template.as_str())),
            (
                "rerun_of",
                status.origin.rerun_of.map_or(Value::Null, Value::Int),
            ),
            ("by_reconciler", Value::Bool(status.origin.by_reconciler)),
            ("summary", summary),
            (
                "log",
                Value::object([
                    ("attempt", Value::Int(status.attempt)),
                    (
                        "bytes",
                        Value::Int(if withheld { 0 } else { log_bytes as i64 }),
                    ),
                    ("segment_bytes", Value::Int(LOG_SEGMENT as i64)),
                    ("withheld", Value::Bool(withheld)),
                ]),
            ),
            (
                "artifacts",
                Value::Array(
                    status
                        .artifacts
                        .iter()
                        .map(|a| {
                            Value::object([
                                ("path", Value::from(a.path.as_str())),
                                ("size", Value::Int(a.size)),
                                ("sha256", Value::from(a.sha256.as_str())),
                            ])
                        })
                        .collect(),
                ),
            ),
        ]);
        stamp(&mut record);
        let body = record.to_json();
        publisher.client.put(
            &format!("data/jobs/{}.json", status.id),
            JSON,
            if status.state == "finished" {
                CACHE_SETTLED
            } else {
                CACHE_CHANGING
            },
            body.as_bytes(),
        )?;
        done.objects += 1;
        done.bytes += body.len();
        Ok(PublishedJob {
            id: status.id,
            change: job.change,
            attempt: status.attempt,
            log_bytes: total as i64,
            summary: new_summary,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_summary_keeps_what_is_short_and_says_what_is_private() {
        let description = JobDescription::parse(
            r#"{"image": "docker.io/library/debian:trixie", "timeout_seconds": 60,
                "command": ["build", "a", "b", "c", "d", "e", "f", "g"],
                "parameters": {"package": "rclcpp", "revision": 3, "test": false,
                               "distribution": {"rclcpp": {}}, "list": [1, 2]},
                "inputs": [{"name": "licence", "url": "stored:licence.dat"},
                           {"name": "tool", "url": "stored:tool.tar"}]}"#,
        )
        .unwrap();
        let summary = job_summary(&description, &[]);
        assert_eq!(
            summary.to_json(),
            r#"{"kind":"run","command":["build","a","b","c","d","e"],"parameters":{"package":"rclcpp","revision":3,"test":false},"private":false}"#
        );
        let summary = job_summary(&description, &["licence.dat".to_string()]);
        assert_eq!(summary.get("private"), Some(&Value::Bool(true)));
    }

    #[test]
    fn a_long_parameter_is_left_out_and_a_long_argument_cut() {
        let long = "x".repeat(300);
        let description = JobDescription::parse(&format!(
            r#"{{"image": "i", "command": ["{long}"], "timeout_seconds": 60,
                "parameters": {{"key": "{long}", "n": 1}}}}"#
        ))
        .unwrap();
        let summary = job_summary(&description, &[]);
        let argument = summary.get("command").unwrap().as_array().unwrap()[0]
            .as_str()
            .unwrap();
        assert_eq!(argument.chars().count(), 201);
        assert_eq!(summary.get("parameters").unwrap().to_json(), r#"{"n":1}"#);
    }

    #[test]
    fn site_files_have_their_content_types() {
        assert_eq!(content_type("index.html"), "text/html; charset=utf-8");
        assert_eq!(content_type("a/site.js"), "text/javascript; charset=utf-8");
        assert_eq!(content_type("README"), "application/octet-stream");
    }

    #[test]
    fn a_document_is_stamped_at_the_front() {
        let mut value = Value::object([("a", Value::Int(1))]);
        stamp(&mut value);
        let members = value.as_object().unwrap();
        assert_eq!(members[0].0, "written_at");
        assert_eq!(members[1].0, "a");
    }
}
