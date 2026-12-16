// Copyright 2026 The ros2ci authors
// SPDX-License-Identifier: Apache-2.0

//! Runs the real coordinator against a real PostgreSQL server and talks
//! to it as a worker would, over HTTP. No containers are involved: the
//! "worker" here is the test itself, which lets it misbehave on purpose.
//!
//! These tests run only when `CI_POSTGRES_URL` names a server whose user
//! may create databases. Each test gets its own database and its own
//! coordinator process, and drops the database afterwards.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use ci_crypto::{base64_encode, hex_encode, sha256};
use ci_http::{Body, Request};
use ci_json::Value;
use ci_net::{Connector, Url};

static NEXT: AtomicU32 = AtomicU32::new(0);

struct Coordinator {
    process: Option<Child>,
    worker_url: String,
    admin_url: String,
    database: String,
    database_url: String,
    data_dir: PathBuf,
    options: Vec<String>,
    worker_port: u16,
    admin_port: u16,
}

fn admin_database_url() -> Option<String> {
    match std::env::var("CI_POSTGRES_URL") {
        Ok(url) if !url.is_empty() => Some(url),
        _ => {
            eprintln!("skipped: CI_POSTGRES_URL is not set");
            None
        }
    }
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

impl Coordinator {
    /// Starts a coordinator on a fresh database. `options` are extra
    /// command-line options, such as a short lease.
    fn start(options: &[&str]) -> Option<Coordinator> {
        let admin_url = admin_database_url()?;
        let config = ci_postgres::Config::parse(&admin_url).unwrap();
        let database = format!(
            "ros2ci_test_{}_{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::SeqCst)
        );
        let mut admin = ci_postgres::Connection::connect(&config).unwrap();
        admin
            .batch(&format!("DROP DATABASE IF EXISTS {database}"))
            .unwrap();
        admin.batch(&format!("CREATE DATABASE {database}")).unwrap();
        let database_url = format!("{}/{database}", admin_url.rsplit_once('/').unwrap().0);

        let data_dir = std::env::temp_dir().join(&database);
        let _ = fs::remove_dir_all(&data_dir);
        let mut coordinator = Coordinator {
            process: None,
            worker_url: String::new(),
            admin_url: String::new(),
            database,
            database_url,
            data_dir,
            options: options.iter().map(|s| s.to_string()).collect(),
            worker_port: free_port(),
            admin_port: free_port(),
        };
        coordinator.worker_url = format!("http://127.0.0.1:{}", coordinator.worker_port);
        coordinator.admin_url = format!("http://127.0.0.1:{}", coordinator.admin_port);
        coordinator.process = Some(coordinator.spawn());
        coordinator.wait_until_listening();
        Some(coordinator)
    }

    fn spawn(&self) -> Child {
        Command::new(env!("CARGO_BIN_EXE_ci-coordinator"))
            .env("CI_DATABASE_URL", &self.database_url)
            .env("CI_PUBLISH_ACCESS_KEY", "test-key")
            .env("CI_PUBLISH_SECRET_KEY", "test-secret")
            .env("CI_OTLP_AUTHORIZATION", "Bearer test-metrics")
            .env("CI_ALERT_AUTHORIZATION", "Bearer test-alerts")
            .env("CI_ALERT_SECRET", "test-alert-secret")
            .arg("--data-dir")
            .arg(&self.data_dir)
            .arg("--worker-listen")
            .arg(format!("127.0.0.1:{}", self.worker_port))
            .arg("--admin-listen")
            .arg(format!("127.0.0.1:{}", self.admin_port))
            .args(&self.options)
            .stderr(Stdio::null())
            .spawn()
            .unwrap()
    }

    fn wait_until_listening(&self) {
        let deadline = Instant::now() + Duration::from_secs(20);
        while Instant::now() < deadline {
            if TcpStream::connect(("127.0.0.1", self.worker_port)).is_ok()
                && TcpStream::connect(("127.0.0.1", self.admin_port)).is_ok()
            {
                return;
            }
            thread::sleep(Duration::from_millis(50));
        }
        panic!("the coordinator did not start listening");
    }

    fn stop(&mut self) {
        if let Some(mut process) = self.process.take() {
            let _ = process.kill();
            let _ = process.wait();
        }
    }

    fn restart(&mut self) {
        self.stop();
        self.process = Some(self.spawn());
        self.wait_until_listening();
    }

    /// The first admin token, which the coordinator wrote to its data
    /// directory when it started.
    fn admin_token(&self) -> String {
        fs::read_to_string(self.data_dir.join("admin-token"))
            .unwrap()
            .trim()
            .to_string()
    }

    /// Sends a request and returns the status and the reply's bytes. A
    /// call to the admin API with no token given uses the admin token.
    fn call(
        &self,
        base: &str,
        method: &str,
        path: &str,
        token: Option<&str>,
        body: Option<&[u8]>,
    ) -> (u16, Vec<u8>) {
        let admin_token;
        let token = match token {
            None if base == self.admin_url => {
                admin_token = self.admin_token();
                Some(admin_token.as_str())
            }
            other => other,
        };
        self.raw(base, method, path, token, body)
    }

    /// Sends a request with exactly the token given, or none.
    fn raw(
        &self,
        base: &str,
        method: &str,
        path: &str,
        token: Option<&str>,
        body: Option<&[u8]>,
    ) -> (u16, Vec<u8>) {
        let url = Url::parse(&format!("{base}{path}")).unwrap();
        let host = url.host_header();
        let authorization = token.map(|t| format!("Bearer {t}"));
        let mut request = Request::new(method, &url.target, &host);
        if let Some(value) = &authorization {
            request = request.header("Authorization", value);
        }
        if let Some(body) = body {
            request = request.body(Body::Bytes(body));
        }
        let mut response = Connector::plain_only().send(&url, request).unwrap();
        let status = response.status;
        (status, response.body_bytes(64 << 20).unwrap())
    }

    fn json(
        &self,
        base: &str,
        method: &str,
        path: &str,
        token: Option<&str>,
        body: Option<Value>,
    ) -> (u16, Value) {
        let text = body.map(|b| b.to_json());
        let (status, bytes) = self.call(
            base,
            method,
            path,
            token,
            text.as_deref().map(str::as_bytes),
        );
        let value = ci_json::parse_bytes(&bytes).unwrap_or_else(|e| {
            panic!("{method} {path} returned {status} with a non-JSON body: {e}")
        });
        (status, value)
    }

    fn admin(&self, method: &str, path: &str, body: Option<Value>) -> (u16, Value) {
        self.json(&self.admin_url, method, path, None, body)
    }

    fn worker(&self, path: &str, token: &str, body: Value) -> (u16, Value) {
        self.json(&self.worker_url, "POST", path, Some(token), Some(body))
    }

    /// Creates an enrolment token for a pool and registers a worker with
    /// it, returning the worker's session token.
    fn register(&self, pool: &str, os: &str, arch: &str) -> String {
        let (status, reply) = self.admin(
            "POST",
            "/admin/v1/worker-tokens",
            Some(Value::object([
                ("name", Value::from("test worker")),
                ("pool", Value::from(pool)),
            ])),
        );
        assert_eq!(status, 201, "{reply:?}");
        let enrolment = reply.get("token").unwrap().as_str().unwrap().to_string();
        let (status, reply) = self.worker(
            "/worker/v1/register",
            &enrolment,
            Value::object([
                ("protocol_version", Value::Int(1)),
                ("os", Value::from(os)),
                ("arch", Value::from(arch)),
            ]),
        );
        assert_eq!(status, 200, "{reply:?}");
        assert_eq!(reply.get("pool").unwrap().as_str(), Some(pool));
        reply
            .get("session_token")
            .unwrap()
            .as_str()
            .unwrap()
            .to_string()
    }

    fn submit(&self, pool: &str, os: &str, arch: &str) -> i64 {
        let (status, reply) =
            self.admin("POST", "/admin/v1/jobs", Some(job_request(pool, os, arch)));
        assert_eq!(status, 201, "{reply:?}");
        reply.get("job_id").unwrap().as_i64().unwrap()
    }

    /// Claims a job, returning its id and attempt number.
    fn claim(&self, session: &str) -> Option<(i64, i64)> {
        let (status, reply) = self.worker("/worker/v1/claim", session, Value::object::<&str>([]));
        assert_eq!(status, 200, "{reply:?}");
        let job = reply.get("job").unwrap();
        if job.is_null() {
            return None;
        }
        assert_eq!(
            job.get("description")
                .unwrap()
                .get("image")
                .unwrap()
                .as_str(),
            Some("registry.example/image@sha256:0123")
        );
        Some((
            job.get("job_id").unwrap().as_i64().unwrap(),
            job.get("attempt").unwrap().as_i64().unwrap(),
        ))
    }

    /// Claims, waiting out a retry delay if there is one.
    fn claim_eventually(&self, session: &str) -> (i64, i64) {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            if let Some(job) = self.claim(session) {
                return job;
            }
            assert!(Instant::now() < deadline, "no job became claimable");
            thread::sleep(Duration::from_millis(200));
        }
    }

    fn report(&self, session: &str, job: (i64, i64), offset: i64, chunk: &[u8]) -> (String, i64) {
        let (status, reply) = self.worker(
            "/worker/v1/report",
            session,
            Value::object([
                ("job_id", Value::Int(job.0)),
                ("attempt", Value::Int(job.1)),
                ("log_offset", Value::Int(offset)),
                ("log_base64", Value::from(base64_encode(chunk))),
            ]),
        );
        assert_eq!(status, 200, "{reply:?}");
        (
            reply.get("action").unwrap().as_str().unwrap().to_string(),
            reply.get("log_offset").unwrap().as_i64().unwrap(),
        )
    }

    fn finish(
        &self,
        session: &str,
        job: (i64, i64),
        outcome: &str,
        artifacts: Vec<Value>,
    ) -> (u16, Value) {
        self.worker(
            "/worker/v1/finish",
            session,
            Value::object([
                ("job_id", Value::Int(job.0)),
                ("attempt", Value::Int(job.1)),
                ("outcome", Value::from(outcome)),
                (
                    "exit_code",
                    if outcome == "success" {
                        Value::Int(0)
                    } else {
                        Value::Null
                    },
                ),
                ("message", Value::from(format!("test says {outcome}"))),
                ("image_id", Value::from("sha256:abcd")),
                ("artifacts", Value::Array(artifacts)),
            ]),
        )
    }

    fn status(&self, job_id: i64) -> Value {
        let (status, reply) = self.admin("GET", &format!("/admin/v1/jobs/{job_id}"), None);
        assert_eq!(status, 200, "{reply:?}");
        reply
    }

    fn wait_for_state(&self, job_id: i64, state: &str) -> Value {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let status = self.status(job_id);
            if status.get("state").unwrap().as_str() == Some(state) {
                return status;
            }
            assert!(
                Instant::now() < deadline,
                "job {job_id} never became {state}: {status:?}"
            );
            thread::sleep(Duration::from_millis(200));
        }
    }
}

impl Drop for Coordinator {
    fn drop(&mut self) {
        self.stop();
        let _ = fs::remove_dir_all(&self.data_dir);
        if let Some(url) = admin_database_url() {
            if let Ok(mut admin) =
                ci_postgres::Connection::connect(&ci_postgres::Config::parse(&url).unwrap())
            {
                let _ = admin.batch(&format!(
                    "DROP DATABASE IF EXISTS {} WITH (FORCE)",
                    self.database
                ));
            }
        }
    }
}

fn description() -> Value {
    Value::object([
        ("image", Value::from("registry.example/image@sha256:0123")),
        ("command", Value::strings(["run"])),
        ("timeout_seconds", Value::Int(60)),
    ])
}

fn job_request(pool: &str, os: &str, arch: &str) -> Value {
    Value::object([
        ("pool", Value::from(pool)),
        ("os", Value::from(os)),
        ("arch", Value::from(arch)),
        ("description", description()),
    ])
}

fn str_of<'a>(value: &'a Value, key: &str) -> &'a str {
    value.get(key).unwrap().as_str().unwrap()
}

#[test]
fn a_job_from_submission_to_finish() {
    let Some(c) = Coordinator::start(&[]) else {
        return;
    };
    let session = c.register("release", "linux", "amd64");
    assert_eq!(c.claim(&session), None, "nothing is queued yet");

    let job_id = c.submit("release", "linux", "amd64");
    assert_eq!(str_of(&c.status(job_id), "state"), "queued");
    let job = c.claim(&session).unwrap();
    assert_eq!(job, (job_id, 1));
    assert_eq!(str_of(&c.status(job_id), "state"), "running");
    assert_eq!(
        c.claim(&session),
        None,
        "a running job is not handed out twice"
    );

    // The log arrives in pieces, with one piece sent twice and one sent
    // too early, as happens when replies are lost.
    assert_eq!(
        c.report(&session, job, 0, b"first line\n"),
        ("continue".to_string(), 11)
    );
    assert_eq!(
        c.report(&session, job, 0, b"first line\n"),
        ("continue".to_string(), 11)
    );
    assert_eq!(
        c.report(&session, job, 50, b"from the future"),
        ("continue".to_string(), 11)
    );
    assert_eq!(
        c.report(&session, job, 11, b"second \xff line\n"),
        ("continue".to_string(), 25)
    );
    assert_eq!(
        c.report(&session, job, 20, b"line\nthird\n"),
        ("continue".to_string(), 31)
    );

    let artifact = b"{\"tests\": []}".to_vec();
    let path = format!("/worker/v1/jobs/{job_id}/attempts/1/artifacts/out/results.json");
    let (status, reply) = c.json(&c.worker_url, "PUT", &path, Some(&session), None);
    assert_eq!(status, 200, "an empty upload is allowed: {reply:?}");
    let (status, bytes) = c.call(&c.worker_url, "PUT", &path, Some(&session), Some(&artifact));
    assert_eq!(status, 200);
    let reply = ci_json::parse_bytes(&bytes).unwrap();
    assert_eq!(reply.get("size").unwrap().as_i64(), Some(13));
    assert_eq!(str_of(&reply, "sha256"), hex_encode(&sha256(&artifact)));

    let manifest = vec![Value::object([
        ("path", Value::from("out/results.json")),
        ("size", Value::Int(13)),
        ("sha256", Value::from(hex_encode(&sha256(&artifact)))),
    ])];
    let (status, reply) = c.finish(&session, job, "success", manifest.clone());
    assert_eq!(status, 200, "{reply:?}");
    // A Finish whose reply was lost is sent again, and is harmless.
    let (status, _) = c.finish(&session, job, "success", manifest);
    assert_eq!(status, 200);

    let done = c.status(job_id);
    assert_eq!(str_of(&done, "state"), "finished");
    assert_eq!(str_of(&done, "outcome"), "success");
    assert_eq!(done.get("exit_code").unwrap().as_i64(), Some(0));
    assert_eq!(str_of(&done, "image_id"), "sha256:abcd");
    assert_eq!(done.get("attempt").unwrap().as_i64(), Some(1));
    assert!(str_of(&done, "finished_at").ends_with('Z'));
    let listed = done.get("artifacts").unwrap().as_array().unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(str_of(&listed[0], "path"), "out/results.json");

    let (status, log) = c.call(
        &c.admin_url,
        "GET",
        &format!("/admin/v1/jobs/{job_id}/log"),
        None,
        None,
    );
    assert_eq!(status, 200);
    assert_eq!(log, b"first line\nsecond \xff line\nthird\n");
    let (status, fetched) = c.call(
        &c.admin_url,
        "GET",
        &format!("/admin/v1/jobs/{job_id}/artifacts/out/results.json"),
        None,
        None,
    );
    assert_eq!(status, 200);
    assert_eq!(fetched, artifact);

    // Once finished, the job takes no more reports.
    assert_eq!(c.report(&session, job, 31, b"late").0, "abandon");
}

#[test]
fn calls_without_a_valid_token_are_refused() {
    let Some(c) = Coordinator::start(&[]) else {
        return;
    };
    let session = c.register("release", "linux", "amd64");
    let empty = || Some(Value::object::<&str>([]));
    for path in ["/worker/v1/claim", "/worker/v1/report", "/worker/v1/finish"] {
        assert_eq!(
            c.json(&c.worker_url, "POST", path, None, empty()).0,
            401,
            "{path} with no token"
        );
        assert_eq!(
            c.json(&c.worker_url, "POST", path, Some("not-a-token"), empty())
                .0,
            401,
            "{path} with a made-up token"
        );
    }
    let upload = "/worker/v1/jobs/1/attempts/1/artifacts/x";
    assert_eq!(
        c.call(&c.worker_url, "PUT", upload, None, Some(b"x")).0,
        401
    );

    let register = |token: Option<&str>| {
        c.json(
            &c.worker_url,
            "POST",
            "/worker/v1/register",
            token,
            Some(Value::object([
                ("protocol_version", Value::Int(1)),
                ("os", Value::from("linux")),
                ("arch", Value::from("amd64")),
            ])),
        )
        .0
    };
    assert_eq!(register(None), 401);
    assert_eq!(register(Some("not-a-token")), 401);
    // A session token is not an enrolment token.
    assert_eq!(register(Some(&session)), 401);

    // The admin API is not reachable through the worker listener, with or
    // without a worker's token.
    for token in [None, Some(session.as_str())] {
        assert_eq!(
            c.json(
                &c.worker_url,
                "POST",
                "/admin/v1/jobs",
                token,
                Some(job_request("release", "linux", "amd64"))
            )
            .0,
            404
        );
        assert_eq!(
            c.json(
                &c.worker_url,
                "POST",
                "/admin/v1/worker-tokens",
                token,
                empty()
            )
            .0,
            404
        );
        assert_eq!(
            c.json(&c.worker_url, "GET", "/admin/v1/jobs/1", token, None)
                .0,
            404
        );
    }
    // And the worker API is not on the admin listener: a worker's token
    // is not an admin token, and with an admin token the path is unknown.
    let claim = |token: &str| {
        c.raw(
            &c.admin_url,
            "POST",
            "/worker/v1/claim",
            Some(token),
            Some(b"{}"),
        )
        .0
    };
    assert_eq!(claim(&session), 401);
    assert_eq!(claim(&c.admin_token()), 404);
}

#[test]
fn a_worker_only_gets_jobs_for_its_pool_and_platform() {
    let Some(c) = Coordinator::start(&[]) else {
        return;
    };
    let release = c.register("release", "linux", "amd64");
    let pull_request = c.register("pull-request", "linux", "amd64");
    let windows = c.register("release", "windows", "amd64");
    let arm = c.register("release", "linux", "arm64");

    let job_id = c.submit("release", "linux", "amd64");
    assert_eq!(c.claim(&pull_request), None, "wrong pool");
    assert_eq!(c.claim(&windows), None, "wrong operating system");
    assert_eq!(c.claim(&arm), None, "wrong architecture");
    assert_eq!(c.claim(&release), Some((job_id, 1)));

    // One worker cannot act on another worker's job.
    assert_eq!(
        c.report(&pull_request, (job_id, 1), 0, b"intruder").0,
        "abandon"
    );
    assert_eq!(
        c.finish(&pull_request, (job_id, 1), "success", vec![]).0,
        409
    );
    let upload = format!("/worker/v1/jobs/{job_id}/attempts/1/artifacts/x");
    assert_eq!(
        c.call(
            &c.worker_url,
            "PUT",
            &upload,
            Some(&pull_request),
            Some(b"x")
        )
        .0,
        409
    );
    assert_eq!(str_of(&c.status(job_id), "state"), "running");
    assert_eq!(c.status(job_id).get("log_bytes").unwrap().as_i64(), Some(0));
}

#[test]
fn jobs_are_handed_out_oldest_first_and_only_once() {
    let Some(c) = Coordinator::start(&[]) else {
        return;
    };
    let sessions: Vec<String> = (0..4)
        .map(|_| c.register("release", "linux", "amd64"))
        .collect();
    let submitted: Vec<i64> = (0..12)
        .map(|_| c.submit("release", "linux", "amd64"))
        .collect();

    // Four workers claim at once until the queue is empty.
    let claimed: Vec<i64> = thread::scope(|scope| {
        let handles: Vec<_> = sessions
            .iter()
            .map(|session| {
                let c = &c;
                scope.spawn(move || {
                    let mut mine = Vec::new();
                    while let Some((job_id, attempt)) = c.claim(session) {
                        assert_eq!(attempt, 1);
                        mine.push(job_id);
                    }
                    mine
                })
            })
            .collect();
        handles
            .into_iter()
            .flat_map(|h| h.join().unwrap())
            .collect()
    });
    let mut sorted = claimed.clone();
    sorted.sort();
    assert_eq!(sorted, submitted, "every job claimed exactly once");

    let c2 = Coordinator::start(&[]).unwrap();
    let session = c2.register("release", "linux", "amd64");
    let ids: Vec<i64> = (0..3)
        .map(|_| c2.submit("release", "linux", "amd64"))
        .collect();
    let order: Vec<i64> = (0..3).map(|_| c2.claim(&session).unwrap().0).collect();
    assert_eq!(order, ids, "oldest first");
}

#[test]
fn a_silent_worker_loses_its_job() {
    let Some(c) = Coordinator::start(&[
        "--lease-seconds",
        "2",
        "--report-interval-seconds",
        "1",
        "--retry-backoff-seconds",
        "1",
        "--max-infrastructure-failures",
        "2",
    ]) else {
        return;
    };
    let lost = c.register("release", "linux", "amd64");
    let healthy = c.register("release", "linux", "amd64");
    let job_id = c.submit("release", "linux", "amd64");

    let first = c.claim(&lost).unwrap();
    assert_eq!(first, (job_id, 1));
    assert_eq!(c.report(&lost, first, 0, b"attempt one\n").0, "continue");
    // The worker goes quiet. The lease runs out and the job is requeued.
    let status = c.wait_for_state(job_id, "queued");
    assert_eq!(
        status.get("infrastructure_failures").unwrap().as_i64(),
        Some(1)
    );

    let second = c.claim_eventually(&healthy);
    assert_eq!(second, (job_id, 2), "the same job, as a new attempt");

    // The first worker comes back. Nothing it sends is accepted.
    assert_eq!(c.report(&lost, first, 12, b"too late\n").0, "abandon");
    assert_eq!(c.finish(&lost, first, "success", vec![]).0, 409);
    let upload = format!("/worker/v1/jobs/{job_id}/attempts/1/artifacts/x");
    assert_eq!(
        c.call(&c.worker_url, "PUT", &upload, Some(&lost), Some(b"x"))
            .0,
        409
    );
    // Not even with the new attempt's number, which it could guess.
    assert_eq!(c.report(&lost, second, 0, b"guess").0, "abandon");

    // The second attempt's log starts from nothing.
    assert_eq!(
        c.report(&healthy, second, 0, b"attempt two\n"),
        ("continue".to_string(), 12)
    );
    let (_, log) = c.call(
        &c.admin_url,
        "GET",
        &format!("/admin/v1/jobs/{job_id}/log"),
        None,
        None,
    );
    assert_eq!(log, b"attempt two\n");

    // The second worker goes quiet too. That is the limit: the job ends.
    let done = c.wait_for_state(job_id, "finished");
    assert_eq!(str_of(&done, "outcome"), "infrastructure_failure");
    assert_eq!(
        done.get("infrastructure_failures").unwrap().as_i64(),
        Some(2)
    );
    assert_eq!(c.claim(&healthy), None);
}

#[test]
fn reporting_keeps_the_lease_alive() {
    let Some(c) = Coordinator::start(&["--lease-seconds", "2", "--report-interval-seconds", "1"])
    else {
        return;
    };
    let session = c.register("release", "linux", "amd64");
    let job_id = c.submit("release", "linux", "amd64");
    let job = c.claim(&session).unwrap();
    // Three times the lease, with a report every half second.
    let end = Instant::now() + Duration::from_secs(6);
    while Instant::now() < end {
        assert_eq!(c.report(&session, job, 0, b"").0, "continue");
        thread::sleep(Duration::from_millis(500));
    }
    assert_eq!(str_of(&c.status(job_id), "state"), "running");
    assert_eq!(c.finish(&session, job, "success", vec![]).0, 200);
}

#[test]
fn an_infrastructure_failure_is_retried_with_a_delay() {
    let Some(c) = Coordinator::start(&[
        "--retry-backoff-seconds",
        "2",
        "--max-infrastructure-failures",
        "3",
    ]) else {
        return;
    };
    let session = c.register("release", "linux", "amd64");
    let job_id = c.submit("release", "linux", "amd64");

    let first = c.claim(&session).unwrap();
    assert_eq!(
        c.finish(&session, first, "infrastructure_failure", vec![])
            .0,
        200
    );
    let status = c.status(job_id);
    assert_eq!(str_of(&status, "state"), "queued");
    assert_eq!(
        str_of(&status, "message"),
        "test says infrastructure_failure"
    );
    assert_eq!(c.claim(&session), None, "the retry waits out its delay");

    let started = Instant::now();
    let second = c.claim_eventually(&session);
    assert_eq!(second, (job_id, 2));
    assert!(
        started.elapsed() >= Duration::from_millis(1000),
        "the delay was not applied"
    );
    assert_eq!(
        c.finish(&session, second, "infrastructure_failure", vec![])
            .0,
        200
    );

    let third = c.claim_eventually(&session);
    assert_eq!(third, (job_id, 3));
    assert_eq!(
        c.finish(&session, third, "infrastructure_failure", vec![])
            .0,
        200
    );
    let done = c.status(job_id);
    assert_eq!(str_of(&done, "state"), "finished");
    assert_eq!(str_of(&done, "outcome"), "infrastructure_failure");

    // A build failure, by contrast, is final the first time.
    let other = c.submit("release", "linux", "amd64");
    let job = c.claim(&session).unwrap();
    assert_eq!(c.finish(&session, job, "build_failure", vec![]).0, 200);
    let done = c.status(other);
    assert_eq!(
        (str_of(&done, "state"), str_of(&done, "outcome")),
        ("finished", "build_failure")
    );
}

#[test]
fn cancelling_jobs() {
    let Some(c) = Coordinator::start(&[]) else {
        return;
    };
    let session = c.register("release", "linux", "amd64");

    // A waiting job is cancelled at once and is never handed out.
    let waiting = c.submit("release", "linux", "amd64");
    let (status, reply) = c.admin("POST", &format!("/admin/v1/jobs/{waiting}/cancel"), None);
    assert_eq!(status, 200);
    assert_eq!(
        (str_of(&reply, "state"), str_of(&reply, "outcome")),
        ("finished", "cancelled")
    );
    assert_eq!(c.claim(&session), None);

    // A running job is told at its next report.
    let running = c.submit("release", "linux", "amd64");
    let job = c.claim(&session).unwrap();
    assert_eq!(c.report(&session, job, 0, b"working\n").0, "continue");
    assert_eq!(
        c.admin("POST", &format!("/admin/v1/jobs/{running}/cancel"), None)
            .0,
        200
    );
    assert_eq!(str_of(&c.status(running), "state"), "running");
    assert_eq!(c.report(&session, job, 8, b"").0, "cancel");
    assert_eq!(c.finish(&session, job, "cancelled", vec![]).0, 200);
    let done = c.status(running);
    assert_eq!(
        (str_of(&done, "state"), str_of(&done, "outcome")),
        ("finished", "cancelled")
    );

    assert_eq!(c.admin("POST", "/admin/v1/jobs/999999/cancel", None).0, 404);
}

#[test]
fn artifacts_must_match_what_was_uploaded() {
    let Some(c) = Coordinator::start(&[]) else {
        return;
    };
    let session = c.register("release", "linux", "amd64");
    let job_id = c.submit("release", "linux", "amd64");
    let job = c.claim(&session).unwrap();
    let base = format!("/worker/v1/jobs/{job_id}/attempts/1/artifacts");
    assert_eq!(
        c.call(
            &c.worker_url,
            "PUT",
            &format!("{base}/a.txt"),
            Some(&session),
            Some(b"real")
        )
        .0,
        200
    );

    let entry = |path: &str, size: i64, data: &[u8]| {
        Value::object([
            ("path", Value::from(path)),
            ("size", Value::Int(size)),
            ("sha256", Value::from(hex_encode(&sha256(data)))),
        ])
    };
    assert_eq!(
        c.finish(
            &session,
            job,
            "success",
            vec![entry("never-sent.txt", 4, b"real")]
        )
        .0,
        400
    );
    assert_eq!(
        c.finish(&session, job, "success", vec![entry("a.txt", 4, b"fake")])
            .0,
        400
    );
    assert_eq!(
        c.finish(&session, job, "success", vec![entry("a.txt", 5, b"real")])
            .0,
        400
    );
    assert_eq!(
        str_of(&c.status(job_id), "state"),
        "running",
        "a refused Finish changes nothing"
    );

    // Paths that would escape the job's directory, or mean something
    // special on some platform, are refused.
    for bad in [
        "..%2Fescape",
        "a%5Cb",
        "C:x",
        "a/../../b",
        "trailing.",
        ".hidden/..",
        "%2e%2e/x",
    ] {
        let (status, _) = c.call(
            &c.worker_url,
            "PUT",
            &format!("{base}/{bad}"),
            Some(&session),
            Some(b"x"),
        );
        assert!(status == 400 || status == 404, "{bad} got {status}");
    }
    // Uploading the same path again replaces it.
    assert_eq!(
        c.call(
            &c.worker_url,
            "PUT",
            &format!("{base}/a.txt"),
            Some(&session),
            Some(b"newer")
        )
        .0,
        200
    );
    assert_eq!(
        c.finish(&session, job, "success", vec![entry("a.txt", 5, b"newer")])
            .0,
        200
    );
    let (_, fetched) = c.call(
        &c.admin_url,
        "GET",
        &format!("/admin/v1/jobs/{job_id}/artifacts/a.txt"),
        None,
        None,
    );
    assert_eq!(fetched, b"newer");
    assert_eq!(
        c.call(
            &c.admin_url,
            "GET",
            &format!("/admin/v1/jobs/{job_id}/artifacts/other.txt"),
            None,
            None
        )
        .0,
        404
    );
}

#[test]
fn bad_submissions_are_refused() {
    let Some(c) = Coordinator::start(&[]) else {
        return;
    };
    let with_description = |description: Value| {
        Value::object([
            ("pool", Value::from("release")),
            ("os", Value::from("linux")),
            ("arch", Value::from("amd64")),
            ("description", description),
        ])
    };
    let local_input = Value::object([
        ("image", Value::from("img")),
        ("command", Value::strings(["run"])),
        ("timeout_seconds", Value::Int(60)),
        (
            "inputs",
            Value::Array(vec![Value::object([
                ("name", Value::from("passwd")),
                ("url", Value::from("file:///etc/passwd")),
            ])]),
        ),
    ]);
    for (what, body) in [
        ("a file:// input", with_description(local_input)),
        (
            "no command",
            with_description(Value::object([
                ("image", Value::from("img")),
                ("timeout_seconds", Value::Int(60)),
            ])),
        ),
        (
            "a description that is not an object",
            with_description(Value::from("run")),
        ),
        (
            "an upper-case pool",
            job_request("Release", "linux", "amd64"),
        ),
        ("an empty platform", job_request("release", "", "amd64")),
        (
            "no description",
            Value::object([
                ("pool", Value::from("release")),
                ("os", Value::from("linux")),
                ("arch", Value::from("amd64")),
            ]),
        ),
    ] {
        let (status, reply) = c.admin("POST", "/admin/v1/jobs", Some(body));
        assert_eq!(status, 400, "{what}: {reply:?}");
    }
    let (status, _) = c.call(
        &c.admin_url,
        "POST",
        "/admin/v1/jobs",
        None,
        Some(b"not json"),
    );
    assert_eq!(status, 400);
    assert_eq!(
        c.admin("GET", "/admin/v1/jobs/1", None).0,
        404,
        "nothing was stored"
    );
}

#[test]
fn only_one_coordinator_runs_against_a_database() {
    let Some(c) = Coordinator::start(&[]) else {
        return;
    };
    let mut second = Command::new(env!("CARGO_BIN_EXE_ci-coordinator"))
        .env("CI_DATABASE_URL", &c.database_url)
        .arg("--data-dir")
        .arg(&c.data_dir)
        .arg("--worker-listen")
        .arg("127.0.0.1:0")
        .arg("--admin-listen")
        .arg("127.0.0.1:0")
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    let status = loop {
        if let Some(status) = second.try_wait().unwrap() {
            break status;
        }
        if Instant::now() > deadline {
            let _ = second.kill();
            panic!("a second coordinator kept running beside the first");
        }
        thread::sleep(Duration::from_millis(50));
    };
    assert!(!status.success());
    let mut message = String::new();
    std::io::Read::read_to_string(&mut second.stderr.take().unwrap(), &mut message).unwrap();
    assert!(message.contains("another coordinator"), "{message}");
}

/// The coordinator's sessions in its database, by what they call
/// themselves.
fn coordinator_sessions(c: &Coordinator) -> Vec<String> {
    let config = ci_postgres::Config::parse(&c.database_url).unwrap();
    let mut connection = ci_postgres::Connection::connect(&config).unwrap();
    connection
        .query(
            "SELECT application_name FROM pg_stat_activity
             WHERE datname = current_database() AND pid <> pg_backend_pid()",
            &[],
        )
        .unwrap()
        .iter()
        .map(|row| row.text(0).unwrap().to_string())
        .collect()
}

#[test]
fn jobs_claimed_at_the_same_moment_go_to_one_worker_each() {
    let Some(c) = Coordinator::start(&["--database-connections", "4"]) else {
        return;
    };
    let submitted: BTreeSet<i64> = (0..60)
        .map(|_| c.submit("default", "linux", "amd64"))
        .collect();
    let claimed: Vec<(i64, i64)> = thread::scope(|scope| {
        let workers: Vec<_> = (0..8)
            .map(|_| {
                scope.spawn(|| {
                    let session = c.register("default", "linux", "amd64");
                    let mut mine = Vec::new();
                    while let Some(job) = c.claim(&session) {
                        mine.push(job);
                    }
                    mine
                })
            })
            .collect();
        workers
            .into_iter()
            .flat_map(|worker| worker.join().unwrap())
            .collect()
    });
    assert_eq!(claimed.len(), 60, "every job was claimed, and only once");
    assert_eq!(
        claimed.iter().map(|(id, _)| *id).collect::<BTreeSet<_>>(),
        submitted
    );
    assert!(claimed.iter().all(|(_, attempt)| *attempt == 1));

    // The calls ran over several sessions, no more than allowed, and
    // all of them this one coordinator's.
    let sessions = coordinator_sessions(&c);
    assert!(
        (2..=4).contains(&sessions.len()),
        "{} sessions",
        sessions.len()
    );
    assert!(sessions[0].starts_with("ros2ci coordinator "));
    assert!(sessions.iter().all(|name| *name == sessions[0]));
}

#[test]
fn a_session_that_is_not_its_own_keeps_a_coordinator_out() {
    let Some(mut c) = Coordinator::start(&[]) else {
        return;
    };
    c.stop();
    let config = ci_postgres::Config::parse(&c.database_url).unwrap();
    // First as a coordinator from before there was a pool held the
    // lock, then as a session of another coordinator of today does.
    for take in ["pg_advisory_lock", "pg_advisory_lock_shared"] {
        let mut other = ci_postgres::Connection::connect(&config).unwrap();
        other
            .query(&format!("SELECT {take}($1)"), &[0x726f_7332_6369i64.into()])
            .unwrap();
        let output = Command::new(env!("CARGO_BIN_EXE_ci-coordinator"))
            .env("CI_DATABASE_URL", &c.database_url)
            .arg("--data-dir")
            .arg(&c.data_dir)
            .arg("--worker-listen")
            .arg("127.0.0.1:0")
            .arg("--admin-listen")
            .arg("127.0.0.1:0")
            .output()
            .unwrap();
        assert!(!output.status.success(), "{take}");
        let message = String::from_utf8_lossy(&output.stderr);
        assert!(message.contains("another coordinator"), "{take}: {message}");
    }
    // With those sessions gone it starts again.
    c.process = Some(c.spawn());
    c.wait_until_listening();
    assert_eq!(c.admin("GET", "/admin/v1/workers", None).0, 200);
}

#[test]
fn a_restart_loses_nothing() {
    let Some(mut c) =
        Coordinator::start(&["--lease-seconds", "3", "--report-interval-seconds", "1"])
    else {
        return;
    };
    let session = c.register("release", "linux", "amd64");
    let running = c.submit("release", "linux", "amd64");
    let queued = c.submit("release", "linux", "amd64");
    let job = c.claim(&session).unwrap();
    assert_eq!(
        c.report(&session, job, 0, b"before the restart\n"),
        ("continue".to_string(), 19)
    );

    // The coordinator is down for longer than the lease.
    c.stop();
    thread::sleep(Duration::from_secs(4));
    c.process = Some(c.spawn());
    c.wait_until_listening();

    // The same session still works, the job is still this worker's, and
    // the log carries on where it stopped.
    assert_eq!(str_of(&c.status(running), "state"), "running");
    assert_eq!(
        c.report(&session, job, 19, b"after the restart\n"),
        ("continue".to_string(), 37)
    );
    assert_eq!(c.finish(&session, job, "success", vec![]).0, 200);
    let (_, log) = c.call(
        &c.admin_url,
        "GET",
        &format!("/admin/v1/jobs/{running}/log"),
        None,
        None,
    );
    assert_eq!(log, b"before the restart\nafter the restart\n");

    // The queue survived too.
    assert_eq!(c.claim(&session), Some((queued, 1)));
    c.restart();
    assert_eq!(str_of(&c.status(queued), "state"), "running");
}

#[test]
fn the_admin_api_needs_an_admin_token() {
    // This test makes more refused calls than one address is allowed.
    let Some(mut c) = Coordinator::start(&["--admin-refused-per-minute", "1000"]) else {
        return;
    };
    let session = c.register("release", "linux", "amd64");
    let job_id = c.submit("release", "linux", "amd64");
    let job = c.claim(&session).unwrap();
    assert_eq!(
        c.report(&session, job, 0, b"secret build output\n").0,
        "continue"
    );

    // Every admin path, with no token, a made-up token, a worker's session
    // token, and a token in the wrong scheme.
    let first = c.admin_token();
    let basic = format!("Basic {first}");
    let paths = [
        ("POST", "/admin/v1/jobs".to_string()),
        ("GET", format!("/admin/v1/jobs/{job_id}")),
        ("GET", format!("/admin/v1/jobs/{job_id}/log")),
        ("GET", format!("/admin/v1/jobs/{job_id}/artifacts/x")),
        ("POST", format!("/admin/v1/jobs/{job_id}/cancel")),
        ("POST", "/admin/v1/worker-tokens".to_string()),
        ("POST", "/admin/v1/worker-tokens/1/revoke".to_string()),
        ("POST", "/admin/v1/admin-tokens".to_string()),
        ("POST", "/admin/v1/admin-tokens/1/revoke".to_string()),
        ("GET", "/admin/v1/no-such-path".to_string()),
        ("GET", "/".to_string()),
    ];
    for (method, path) in &paths {
        for token in [None, Some("not-a-token"), Some(session.as_str()), Some("")] {
            let (status, body) = c.raw(&c.admin_url, method, path, token, Some(b"{}"));
            assert_eq!(status, 401, "{method} {path} with token {token:?}");
            assert!(
                !String::from_utf8_lossy(&body).contains("secret"),
                "{method} {path}"
            );
        }
        // "Basic" in place of "Bearer" is not accepted either.
        let url = Url::parse(&format!("{}{path}", c.admin_url)).unwrap();
        let host = url.host_header();
        let response = Connector::plain_only()
            .send(
                &url,
                Request::new(method, &url.target, &host).header("Authorization", &basic),
            )
            .unwrap();
        assert_eq!(response.status, 401, "{method} {path} with Basic");
    }
    // Nothing above had any effect.
    let status = c.status(job_id);
    assert_eq!(str_of(&status, "state"), "running");
    assert_eq!(
        status.get("cancel_requested").unwrap().as_bool(),
        Some(false)
    );

    // With the admin token, an unknown path is simply not found.
    assert_eq!(
        c.call(&c.admin_url, "GET", "/admin/v1/no-such-path", None, None)
            .0,
        404
    );

    // The token is stored only as a hash.
    let mut database =
        ci_postgres::Connection::connect(&ci_postgres::Config::parse(&c.database_url).unwrap())
            .unwrap();
    let stored = database
        .query("SELECT token_hash FROM admin_tokens", &[])
        .unwrap();
    assert_eq!(stored.len(), 1);
    assert_eq!(
        stored.first().unwrap().text(0).unwrap(),
        hex_encode(&sha256(first.as_bytes()))
    );
    drop(database);

    // The token file can be read only by its owner.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = fs::metadata(c.data_dir.join("admin-token"))
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600);
    }

    // A restart keeps the token: no second one is created.
    c.restart();
    assert_eq!(c.admin_token(), first);
    assert_eq!(str_of(&c.status(job_id), "state"), "running");
}

#[test]
fn admin_tokens_can_be_issued_and_revoked() {
    let Some(mut c) = Coordinator::start(&[]) else {
        return;
    };
    let first = c.admin_token();
    let with = |token: &str, method: &str, path: &str, body: Option<Value>| {
        let text = body.map(|b| b.to_json());
        let (status, bytes) = c.raw(
            &c.admin_url,
            method,
            path,
            Some(token),
            text.as_deref().map(str::as_bytes),
        );
        (status, ci_json::parse_bytes(&bytes).unwrap())
    };
    let name = |text: &str| Some(Value::object([("name", Value::from(text))]));

    let (status, reply) = with(
        &first,
        "POST",
        "/admin/v1/admin-tokens",
        name("second administrator"),
    );
    assert_eq!(status, 201, "{reply:?}");
    let second = str_of(&reply, "token").to_string();
    let second_id = reply.get("token_id").unwrap().as_i64().unwrap();
    assert_ne!(second, first);
    assert_eq!(
        with(&first, "POST", "/admin/v1/admin-tokens", name("")).0,
        400
    );
    assert_eq!(with(&first, "POST", "/admin/v1/admin-tokens", None).0, 400);

    // The new token works, and can revoke the first.
    let job_id = {
        let (status, reply) = with(
            &second,
            "POST",
            "/admin/v1/jobs",
            Some(job_request("release", "linux", "amd64")),
        );
        assert_eq!(status, 201, "{reply:?}");
        reply.get("job_id").unwrap().as_i64().unwrap()
    };
    assert_eq!(
        with(&second, "POST", "/admin/v1/admin-tokens/1/revoke", None).0,
        200
    );
    assert_eq!(
        with(&first, "GET", &format!("/admin/v1/jobs/{job_id}"), None).0,
        401
    );
    assert_eq!(
        with(&second, "GET", &format!("/admin/v1/jobs/{job_id}"), None).0,
        200
    );
    // Revoking twice, or revoking a token that never existed, is reported.
    assert_eq!(
        with(&second, "POST", "/admin/v1/admin-tokens/1/revoke", None).0,
        404
    );
    assert_eq!(
        with(&second, "POST", "/admin/v1/admin-tokens/999/revoke", None).0,
        404
    );
    assert_eq!(
        with(&second, "POST", "/admin/v1/admin-tokens/x/revoke", None).0,
        404
    );

    // A revoked token stays revoked across a restart, and no new first
    // token appears while another token still works.
    let (worker_port, admin_port) = (c.worker_port, c.admin_port);
    c.restart();
    assert_eq!((c.worker_port, c.admin_port), (worker_port, admin_port));
    assert_eq!(
        c.raw(
            &c.admin_url,
            "GET",
            &format!("/admin/v1/jobs/{job_id}"),
            Some(&first),
            None
        )
        .0,
        401
    );
    assert_eq!(
        c.raw(
            &c.admin_url,
            "GET",
            &format!("/admin/v1/jobs/{job_id}"),
            Some(&second),
            None
        )
        .0,
        200
    );
    assert_eq!(c.admin_token(), first, "the token file was not rewritten");

    // If every token is revoked, the next start makes a new first token,
    // so an administrator who can read the data directory can get back in.
    let revoke = format!("/admin/v1/admin-tokens/{second_id}/revoke");
    assert_eq!(
        c.raw(&c.admin_url, "POST", &revoke, Some(&second), None).0,
        200
    );
    assert_eq!(
        c.raw(
            &c.admin_url,
            "GET",
            &format!("/admin/v1/jobs/{job_id}"),
            Some(&second),
            None
        )
        .0,
        401
    );
    c.restart();
    let third = c.admin_token();
    assert_ne!(third, first);
    assert_ne!(third, second);
    assert_eq!(
        c.raw(
            &c.admin_url,
            "GET",
            &format!("/admin/v1/jobs/{job_id}"),
            Some(&third),
            None
        )
        .0,
        200
    );
}

#[test]
fn a_revoked_worker_token_shuts_its_workers_out() {
    let Some(c) = Coordinator::start(&[]) else {
        return;
    };
    let session = c.register("release", "linux", "amd64");
    let other = c.register("release", "linux", "amd64");
    let job_id = c.submit("release", "linux", "amd64");
    let job = c.claim(&session).unwrap();

    // The first registration used worker token 1.
    assert_eq!(
        c.admin("POST", "/admin/v1/worker-tokens/1/revoke", None).0,
        200
    );
    let empty = || Some(Value::object::<&str>([]));
    assert_eq!(
        c.json(
            &c.worker_url,
            "POST",
            "/worker/v1/claim",
            Some(&session),
            empty()
        )
        .0,
        401
    );
    let upload = format!("/worker/v1/jobs/{job_id}/attempts/{}/artifacts/x", job.1);
    assert_eq!(
        c.call(&c.worker_url, "PUT", &upload, Some(&session), Some(b"x"))
            .0,
        401
    );
    // A worker enrolled with a different token is unaffected.
    assert_eq!(c.claim(&other), None);
    assert_eq!(
        c.admin("POST", "/admin/v1/worker-tokens/1/revoke", None).0,
        404
    );
}

#[test]
fn a_draining_worker_is_told_to_shut_down_and_gets_no_jobs() {
    let Some(c) = Coordinator::start(&[]) else {
        return;
    };
    // Workers 1 and 2, in that order.
    let draining = c.register("release", "linux", "amd64");
    let other = c.register("release", "linux", "amd64");
    let claim = |session: &str| {
        let (status, reply) = c.worker("/worker/v1/claim", session, Value::object::<&str>([]));
        assert_eq!(status, 200, "{reply:?}");
        reply
    };
    let shut_down = |reply: &Value| reply.get("shut_down") == Some(&Value::Bool(true));

    // A job the first worker holds when it is drained.
    let held_id = c.submit("release", "linux", "amd64");
    let held = c.claim(&draining).unwrap();
    assert_eq!(held.0, held_id);
    assert!(!shut_down(&claim(&other)));

    assert_eq!(c.admin("POST", "/admin/v1/workers/1/drain", None).0, 200);
    // Draining twice is not an error; an unknown worker is.
    assert_eq!(c.admin("POST", "/admin/v1/workers/1/drain", None).0, 200);
    assert_eq!(c.admin("POST", "/admin/v1/workers/99/drain", None).0, 404);
    assert_eq!(c.admin("POST", "/admin/v1/workers/x/drain", None).0, 404);

    // The job it holds is still its own: it can report and finish.
    let (action, _) = c.report(&draining, held, 0, b"still working\n");
    assert_eq!(action, "continue");
    let (_, listing) = c.admin("GET", "/admin/v1/workers", None);
    let workers = listing.get("workers").unwrap().as_array().unwrap();
    assert_eq!(workers.len(), 2);
    // Newest first.
    assert_eq!(workers[0].get("worker_id").unwrap().as_i64(), Some(2));
    assert_eq!(workers[0].get("draining"), Some(&Value::Bool(false)));
    assert!(workers[0].get("job_id").unwrap().is_null());
    assert_eq!(workers[1].get("worker_id").unwrap().as_i64(), Some(1));
    assert_eq!(workers[1].get("draining"), Some(&Value::Bool(true)));
    assert_eq!(workers[1].get("job_id").unwrap().as_i64(), Some(held_id));
    assert_eq!(str_of(&workers[1], "pool"), "release");

    // With a job waiting, the draining worker is told to stop and the
    // job goes to the other worker.
    let waiting = c.submit("release", "linux", "amd64");
    let reply = claim(&draining);
    assert!(shut_down(&reply), "{reply:?}");
    assert!(reply.get("job").unwrap().is_null());
    assert_eq!(str_of(&c.status(waiting), "state"), "queued");
    assert_eq!(c.claim(&other).map(|job| job.0), Some(waiting));

    // A worker that registers afresh is not draining.
    let again = c.register("release", "linux", "amd64");
    assert!(!shut_down(&claim(&again)));
}

fn build_job(context: &str, extra: &[(&str, Value)]) -> Value {
    let mut description = vec![
        (
            "image".to_string(),
            Value::object([(
                "build",
                Value::object([
                    ("context", Value::from(context)),
                    ("build_file", Value::from("images/test/Dockerfile")),
                ]),
            )]),
        ),
        ("timeout_seconds".to_string(), Value::Int(60)),
    ];
    for (key, value) in extra {
        description.push((key.to_string(), value.clone()));
    }
    Value::object([
        ("pool", Value::from("release")),
        ("os", Value::from("linux")),
        ("arch", Value::from("amd64")),
        ("description", Value::Object(description)),
    ])
}

#[test]
fn stored_files_reach_only_the_jobs_that_name_them() {
    let Some(c) = Coordinator::start(&[]) else {
        return;
    };
    let put = |name: &str, data: &[u8]| {
        c.call(
            &c.admin_url,
            "PUT",
            &format!("/admin/v1/files/{name}"),
            None,
            Some(data),
        )
    };

    // A job cannot name a file that nobody has stored.
    let (status, reply) = c.admin(
        "POST",
        "/admin/v1/jobs",
        Some(build_job(
            "stored:context.tar",
            &[("kind", Value::from("image_build"))],
        )),
    );
    assert_eq!(status, 400, "{reply:?}");

    let (status, body) = put("context.tar", b"first context");
    assert_eq!(status, 200);
    let stored = ci_json::parse_bytes(&body).unwrap();
    assert_eq!(
        str_of(&stored, "sha256"),
        hex_encode(&sha256(b"first context"))
    );
    assert_eq!(put("license.dat", b"the license").0, 200);
    for bad in ["..%2Fescape", "a%2Fb", "trailing.", "sp%20ace"] {
        let (status, _) = put(bad, b"x");
        assert!(status == 400 || status == 404, "{bad} got {status}");
    }
    let (_, listing) = c.admin("GET", "/admin/v1/files", None);
    let names: Vec<&str> = listing
        .get("files")
        .unwrap()
        .as_array()
        .unwrap()
        .iter()
        .map(|f| str_of(f, "name"))
        .collect();
    assert_eq!(names, ["context.tar", "license.dat"]);

    // Three jobs: one builds from the context, one reads the license as
    // an input, and one reads neither.
    let (status, reply) = c.admin(
        "POST",
        "/admin/v1/jobs",
        Some(build_job(
            "stored:context.tar",
            &[("kind", Value::from("image_build"))],
        )),
    );
    assert_eq!(status, 201, "{reply:?}");
    let build_id = reply.get("job_id").unwrap().as_i64().unwrap();
    let licensed = Value::object([
        ("pool", Value::from("release")),
        ("os", Value::from("linux")),
        ("arch", Value::from("amd64")),
        (
            "description",
            Value::object([
                ("image", Value::from("registry.example/image@sha256:0123")),
                ("command", Value::strings(["run"])),
                ("timeout_seconds", Value::Int(60)),
                (
                    "inputs",
                    Value::Array(vec![Value::object([
                        ("name", Value::from("license.dat")),
                        ("url", Value::from("stored:license.dat")),
                    ])]),
                ),
            ]),
        ),
    ]);
    let (status, reply) = c.admin("POST", "/admin/v1/jobs", Some(licensed));
    assert_eq!(status, 201, "{reply:?}");
    let licensed_id = reply.get("job_id").unwrap().as_i64().unwrap();
    let plain_id = c.submit("release", "linux", "amd64");

    let builder = c.register("release", "linux", "amd64");
    let reader = c.register("release", "linux", "amd64");
    let other = c.register("release", "linux", "amd64");

    // The worker that claims the build is told the context's hash.
    let (status, reply) = c.worker("/worker/v1/claim", &builder, Value::object::<&str>([]));
    assert_eq!(status, 200);
    let job = reply.get("job").unwrap();
    assert_eq!(job.get("job_id").unwrap().as_i64(), Some(build_id));
    let build = job
        .get("description")
        .unwrap()
        .get("image")
        .unwrap()
        .get("build")
        .unwrap();
    assert_eq!(
        str_of(build, "context_sha256"),
        hex_encode(&sha256(b"first context"))
    );
    assert_eq!(
        str_of(job.get("description").unwrap(), "kind"),
        "image_build"
    );

    let (_, reply) = c.worker("/worker/v1/claim", &reader, Value::object::<&str>([]));
    assert_eq!(
        reply.get("job").unwrap().get("job_id").unwrap().as_i64(),
        Some(licensed_id)
    );
    let (_, reply) = c.worker("/worker/v1/claim", &other, Value::object::<&str>([]));
    assert_eq!(
        reply.get("job").unwrap().get("job_id").unwrap().as_i64(),
        Some(plain_id)
    );

    let fetch = |token: Option<&str>, job_id: i64, name: &str| {
        c.raw(
            &c.worker_url,
            "GET",
            &format!("/worker/v1/jobs/{job_id}/attempts/1/files/{name}"),
            token,
            None,
        )
    };
    // Each worker gets the file its own job names.
    assert_eq!(
        fetch(Some(&builder), build_id, "context.tar"),
        (200, b"first context".to_vec())
    );
    assert_eq!(
        fetch(Some(&reader), licensed_id, "license.dat"),
        (200, b"the license".to_vec())
    );
    // And nothing else: not a file its job does not name,
    assert_eq!(fetch(Some(&builder), build_id, "license.dat").0, 404);
    assert_eq!(fetch(Some(&other), plain_id, "license.dat").0, 404);
    // not through another worker's job,
    assert_eq!(fetch(Some(&other), licensed_id, "license.dat").0, 409);
    assert_eq!(fetch(Some(&builder), licensed_id, "license.dat").0, 409);
    // not without a token, with a made-up one, or with an admin token,
    assert_eq!(fetch(None, licensed_id, "license.dat").0, 401);
    assert_eq!(
        fetch(Some("not-a-token"), licensed_id, "license.dat").0,
        401
    );
    assert_eq!(
        fetch(Some(&c.admin_token()), licensed_id, "license.dat").0,
        401
    );
    // and not by a path that tries to leave the store.
    for bad in [
        "..%2Flicense.dat",
        "%2e%2e",
        "license.dat%2F..%2Fcontext.tar",
    ] {
        let status = fetch(Some(&reader), licensed_id, bad).0;
        assert!(status == 400 || status == 404, "{bad} got {status}");
    }
    for response in [
        fetch(Some(&other), licensed_id, "license.dat"),
        fetch(None, licensed_id, "license.dat"),
    ] {
        assert!(!String::from_utf8_lossy(&response.1).contains("the license"));
    }

    // Once the job is finished, its worker can no longer fetch the file.
    assert_eq!(
        c.finish(&reader, (licensed_id, 1), "success", vec![]).0,
        200
    );
    assert_eq!(fetch(Some(&reader), licensed_id, "license.dat").0, 409);

    // A stored file can be replaced. A job reads what is stored when it
    // runs, and a build is told the new hash.
    assert_eq!(put("context.tar", b"second context").0, 200);
    assert_eq!(
        fetch(Some(&builder), build_id, "context.tar"),
        (200, b"second context".to_vec())
    );
    assert_eq!(c.finish(&builder, (build_id, 1), "success", vec![]).0, 200);
    let (_, reply) = c.admin(
        "POST",
        "/admin/v1/jobs",
        Some(build_job(
            "stored:context.tar",
            &[("kind", Value::from("image_build"))],
        )),
    );
    let again = reply.get("job_id").unwrap().as_i64().unwrap();
    let (_, reply) = c.worker("/worker/v1/claim", &builder, Value::object::<&str>([]));
    let job = reply.get("job").unwrap();
    assert_eq!(job.get("job_id").unwrap().as_i64(), Some(again));
    let build = job
        .get("description")
        .unwrap()
        .get("image")
        .unwrap()
        .get("build")
        .unwrap();
    assert_eq!(
        str_of(build, "context_sha256"),
        hex_encode(&sha256(b"second context"))
    );

    // Deleting.
    assert_eq!(
        c.call(
            &c.admin_url,
            "DELETE",
            "/admin/v1/files/license.dat",
            None,
            None
        )
        .0,
        200
    );
    assert_eq!(
        c.call(
            &c.admin_url,
            "DELETE",
            "/admin/v1/files/license.dat",
            None,
            None
        )
        .0,
        404
    );
    let (_, listing) = c.admin("GET", "/admin/v1/files", None);
    assert_eq!(listing.get("files").unwrap().as_array().unwrap().len(), 1);
    // Storing needs an admin token like everything else on that API.
    assert_eq!(
        c.raw(
            &c.admin_url,
            "PUT",
            "/admin/v1/files/x",
            Some(&builder),
            Some(b"x")
        )
        .0,
        401
    );
    assert_eq!(
        c.raw(&c.admin_url, "GET", "/admin/v1/files", None, None).0,
        401
    );
}

#[test]
fn build_definitions_are_checked_at_submission() {
    let Some(c) = Coordinator::start(&[]) else {
        return;
    };
    assert_eq!(
        c.call(
            &c.admin_url,
            "PUT",
            "/admin/v1/files/context.tar",
            None,
            Some(b"context")
        )
        .0,
        200
    );
    let hash = hex_encode(&sha256(b"anything"));
    let pinned = |context: &str, hash: Option<&str>| {
        let mut build = vec![
            ("context", Value::from(context)),
            ("build_file", Value::from("Dockerfile")),
        ];
        if let Some(hash) = hash {
            build.push(("context_sha256", Value::from(hash)));
        }
        Value::object([
            ("pool", Value::from("release")),
            ("os", Value::from("linux")),
            ("arch", Value::from("amd64")),
            (
                "description",
                Value::object([
                    ("image", Value::object([("build", Value::object(build))])),
                    ("command", Value::strings(["run"])),
                    ("timeout_seconds", Value::Int(60)),
                ]),
            ),
        ])
    };
    let submit = |body: Value| c.admin("POST", "/admin/v1/jobs", Some(body)).0;
    assert_eq!(submit(pinned("stored:context.tar", None)), 201);
    assert_eq!(
        submit(pinned("https://example.com/c.tar", Some(&hash))),
        201
    );
    // A context from a URL with nothing to pin it.
    assert_eq!(submit(pinned("https://example.com/c.tar", None)), 400);
    // A context read from the worker's own disk.
    assert_eq!(submit(pinned("file:///etc", Some(&hash))), 400);
    assert_eq!(submit(pinned("stored:no-such-context.tar", None)), 400);
    // An image build job that also tries to run something.
    assert_eq!(
        submit(build_job(
            "stored:context.tar",
            &[
                ("kind", Value::from("image_build")),
                ("command", Value::strings(["run"]))
            ]
        )),
        400
    );
    // A run job with a build definition but no command.
    assert_eq!(submit(build_job("stored:context.tar", &[])), 400);
}

#[test]
fn a_build_is_published_into_a_signed_repository() {
    let key_path = std::env::temp_dir().join(format!("ros2ci-test-key-{}", std::process::id()));
    let key =
        ci_openpgp::SigningKey::generate("Test <test@example.invalid>", 1_795_000_000).unwrap();
    fs::write(&key_path, key.to_file_text()).unwrap();
    let repo_url = format!("http://127.0.0.1:{}", free_port());
    let Some(c) = Coordinator::start(&[
        "--signing-key",
        key_path.to_str().unwrap(),
        "--repo-listen",
        repo_url.strip_prefix("http://").unwrap(),
    ]) else {
        return;
    };
    let fetch = |path: &str| c.call(&repo_url, "GET", path, None, None);

    let repository = Value::object([
        ("name", Value::from("test-apt")),
        ("format", Value::from("apt")),
        ("suite", Value::from("resolute")),
        ("version_suffix", Value::from("resolute")),
        ("architectures", Value::strings(["amd64"])),
        ("source_arch", Value::from("amd64")),
    ]);
    let create = |body: &Value| {
        c.admin("POST", "/admin/v1/repositories", Some(body.clone()))
            .0
    };
    assert_eq!(create(&repository), 201);
    assert_eq!(create(&repository), 409, "the name is taken");
    // An empty repository is already signed and served, in each of its
    // three stages.
    for stage in ["building", "testing", "main"] {
        let (status, release) = fetch(&format!("/test-apt/{stage}/dists/resolute/InRelease"));
        assert_eq!(status, 200, "{stage}");
        assert!(String::from_utf8_lossy(&release).contains("-----BEGIN PGP SIGNATURE-----"));
        assert_eq!(
            fetch(&format!("/test-apt/{stage}/key.asc")).1,
            key.public_key_armored().into_bytes()
        );
    }
    assert_eq!(fetch("/test-apt/dists/resolute/InRelease").0, 404);

    // The rebuild counter goes up by one each time it is asked for.
    let next_revision = || {
        let (status, reply) = c.admin(
            "POST",
            "/admin/v1/repositories/test-apt/revisions",
            Some(Value::object([
                ("package", Value::from("my_tool")),
                ("version", Value::from("1.2.3")),
            ])),
        );
        assert_eq!(status, 200, "{reply:?}");
        reply.get("revision").unwrap().as_i64().unwrap()
    };
    assert_eq!(next_revision(), 1);
    assert_eq!(next_revision(), 2);

    // A job that builds one package and describes it.
    let package = b"the bytes of a package";
    let metadata = Value::object([
        ("version", Value::Int(1)),
        ("format", Value::from("deb")),
        (
            "packages",
            Value::Array(vec![Value::object([
                ("file", Value::from("packages/my-tool.deb")),
                ("kind", Value::from("binary")),
                (
                    "fields",
                    Value::Array(vec![
                        Value::strings(["Package", "ros-rolling-my-tool"]),
                        Value::strings(["Version", "1.2.3-2resolute"]),
                        Value::strings(["Architecture", "amd64"]),
                        Value::strings(["Filename", "somewhere/else.deb"]),
                    ]),
                ),
            ])]),
        ),
    ])
    .to_json();
    let session = c.register("release", "linux", "amd64");
    let job_id = c.submit("release", "linux", "amd64");
    let job = c.claim(&session).unwrap();
    let publish = |revision: i64, name: &str| {
        c.admin(
            "POST",
            "/admin/v1/repositories/test-apt/publish",
            Some(Value::object([
                ("job_id", Value::Int(job_id)),
                ("package", Value::from("my_tool")),
                ("version", Value::from("1.2.3")),
                ("revision", Value::Int(revision)),
                ("names", Value::strings([name])),
            ])),
        )
    };
    assert_eq!(
        publish(2, "ros-rolling-my-tool").0,
        409,
        "the job is still running"
    );
    let mut listed = Vec::new();
    for (path, data) in [
        ("packages/my-tool.deb", &package[..]),
        ("repo-metadata.json", metadata.as_bytes()),
    ] {
        let target = format!("/worker/v1/jobs/{job_id}/attempts/1/artifacts/{path}");
        assert_eq!(
            c.call(&c.worker_url, "PUT", &target, Some(&session), Some(data))
                .0,
            200
        );
        listed.push(Value::object([
            ("path", Value::from(path)),
            ("size", Value::Int(data.len() as i64)),
            ("sha256", Value::from(hex_encode(&sha256(data)))),
        ]));
    }
    assert_eq!(c.finish(&session, job, "success", listed).0, 200);

    // What the job built is published only as what it was asked to build.
    assert_eq!(
        publish(3, "ros-rolling-my-tool").0,
        409,
        "revision 3 was never handed out"
    );
    let (status, reply) = publish(2, "libc6");
    assert_eq!(status, 400, "{reply:?}");
    let (status, reply) = publish(1, "ros-rolling-my-tool");
    assert_eq!(status, 400, "the package carries revision 2: {reply:?}");
    let stored = "pool/amd64/my_tool/1.2.3-2resolute/my-tool.deb";
    assert_eq!(fetch(&format!("/test-apt/building/{stored}")).0, 404);

    let (status, reply) = publish(2, "ros-rolling-my-tool");
    assert_eq!(status, 200, "{reply:?}");
    assert_eq!(
        publish(2, "ros-rolling-my-tool").0,
        200,
        "the same build again changes nothing"
    );

    // The index names the file by the path and hash the coordinator
    // gives it, and the top of the index names that index by its hash.
    let (_, packages) = fetch("/test-apt/building/dists/resolute/main/binary-amd64/Packages");
    let packages = String::from_utf8(packages).unwrap();
    assert_eq!(
        packages,
        format!(
            "Package: ros-rolling-my-tool\nVersion: 1.2.3-2resolute\nArchitecture: amd64\n\
             Filename: {stored}\nSize: {}\nSHA256: {}\n",
            package.len(),
            hex_encode(&sha256(package))
        )
    );
    let (_, release) = fetch("/test-apt/building/dists/resolute/Release");
    let index_hash = hex_encode(&sha256(packages.as_bytes()));
    assert!(String::from_utf8(release).unwrap().contains(&format!(
        " {index_hash} {} main/binary-amd64/Packages\n",
        packages.len()
    )));
    assert_eq!(
        fetch(&format!(
            "/test-apt/building/dists/resolute/main/binary-amd64/by-hash/SHA256/{index_hash}"
        ))
        .1,
        packages.as_bytes()
    );
    assert_eq!(fetch(&format!("/test-apt/building/{stored}")).1, package);
    // The build is in building and in no other stage. It did not say
    // what it was built against.
    for stage in ["testing", "main"] {
        let path = format!("/test-apt/{stage}/dists/resolute/main/binary-amd64/Packages");
        assert_eq!(fetch(&path), (200, Vec::new()), "{stage}");
    }
    let (_, building) = c.admin(
        "GET",
        "/admin/v1/repositories/test-apt/stages/building",
        None,
    );
    let listed = building.get("builds").unwrap().as_array().unwrap();
    assert_eq!(listed.len(), 1);
    assert!(listed[0].get("built_against").unwrap().is_null());
    assert_eq!(
        c.admin(
            "GET",
            "/admin/v1/repositories/test-apt/stages/nowhere",
            None
        )
        .0,
        404
    );

    // Another job cannot take the place of a build that is published.
    let other = c.submit("release", "linux", "amd64");
    let other_job = c.claim(&session).unwrap();
    assert_eq!(c.finish(&session, other_job, "success", Vec::new()).0, 200);
    let (status, reply) = c.admin(
        "POST",
        "/admin/v1/repositories/test-apt/publish",
        Some(Value::object([
            ("job_id", Value::Int(other)),
            ("package", Value::from("my_tool")),
            ("version", Value::from("1.2.3")),
            ("revision", Value::Int(2)),
            ("names", Value::strings(["ros-rolling-my-tool"])),
        ])),
    );
    assert_eq!(status, 409, "{reply:?}");

    let (_, status) = c.admin("GET", "/admin/v1/repositories/test-apt", None);
    let builds = status.get("builds").unwrap().as_array().unwrap();
    assert_eq!(builds.len(), 1);
    assert_eq!(builds[0].get("revision").unwrap().as_i64(), Some(2));
    assert_eq!(builds[0].get("job_id").unwrap().as_i64(), Some(job_id));

    // The listener serves the repositories and nothing else.
    for path in [
        "/admin-token",
        "/test-apt/%2e%2e/%2e%2e/admin-token",
        "/test-apt",
        "/",
    ] {
        assert!(matches!(fetch(path).0, 400 | 404), "{path}");
    }
    let _ = fs::remove_file(&key_path);
}

#[test]
fn nothing_is_published_without_a_signing_key() {
    let Some(c) = Coordinator::start(&[]) else {
        return;
    };
    let (status, reply) = c.admin(
        "POST",
        "/admin/v1/repositories",
        Some(Value::object([
            ("name", Value::from("test-rpm")),
            ("format", Value::from("rpm")),
            ("version_suffix", Value::from(".el10")),
            ("architectures", Value::strings(["amd64"])),
            ("source_arch", Value::from("amd64")),
        ])),
    );
    assert_eq!(status, 409, "{reply:?}");
}

#[test]
fn a_release_is_archived_once_and_read_by_hash() {
    let Some(c) = Coordinator::start(&[]) else {
        return;
    };
    let session = c.register("release", "linux", "amd64");
    let commit = "a".repeat(40);

    // A job that leaves a tarball and says what it is.
    let run_archive_job = |tarball: &[u8], commit: &str| {
        let job_id = c.submit("release", "linux", "amd64");
        let job = c.claim(&session).unwrap();
        let record = Value::object([
            ("repository", Value::from("my_repo")),
            ("version", Value::from("1.2.3")),
            ("url", Value::from("https://example.invalid/my_repo.git")),
            ("tag", Value::from("1.2.3")),
            ("commit", Value::from(commit)),
            ("sha256", Value::from(hex_encode(&sha256(tarball)))),
            (
                "packages",
                Value::Array(vec![Value::object([
                    ("name", Value::from("my_tool")),
                    ("path", Value::from("my_tool")),
                    ("version", Value::from("1.2.3")),
                    ("build_type", Value::from("ament_cmake")),
                ])]),
            ),
        ])
        .to_json();
        let mut listed = Vec::new();
        for (path, data) in [
            ("source.tar.gz", tarball),
            ("record.json", record.as_bytes()),
        ] {
            let target = format!("/worker/v1/jobs/{job_id}/attempts/1/artifacts/{path}");
            assert_eq!(
                c.call(&c.worker_url, "PUT", &target, Some(&session), Some(data))
                    .0,
                200
            );
            listed.push(Value::object([
                ("path", Value::from(path)),
                ("size", Value::Int(data.len() as i64)),
                ("sha256", Value::from(hex_encode(&sha256(data)))),
            ]));
        }
        assert_eq!(c.finish(&session, job, "success", listed).0, 200);
        job_id
    };
    let archive = |job_id: i64, commit: &str| {
        c.admin(
            "POST",
            "/admin/v1/archive",
            Some(Value::object([
                ("job_id", Value::Int(job_id)),
                ("rosdistro", Value::from("rolling")),
                ("repository", Value::from("my_repo")),
                ("version", Value::from("1.2.3")),
                ("url", Value::from("https://example.invalid/my_repo.git")),
                ("tag", Value::from("1.2.3")),
                ("commit", Value::from(commit)),
            ])),
        )
    };

    let tarball = b"the bytes of a source tarball";
    let hash = hex_encode(&sha256(tarball));
    let first = run_archive_job(tarball, &commit);
    // The caller says which commit the release is. A job that archived
    // another one is refused.
    let (status, reply) = archive(first, &"b".repeat(40));
    assert_eq!(status, 400, "{reply:?}");
    let (status, reply) = archive(first, &commit);
    assert_eq!(status, 201, "{reply:?}");
    assert_eq!(str_of(&reply, "sha256"), hash);
    assert_eq!(
        archive(first, &commit).0,
        200,
        "the same again changes nothing"
    );

    // A release is never replaced, whatever upstream's tag says later.
    let second = run_archive_job(b"other bytes", &"b".repeat(40));
    let (status, reply) = archive(second, &"b".repeat(40));
    assert_eq!(status, 409, "{reply:?}");
    let (_, listed) = c.admin("GET", "/admin/v1/archive/rolling", None);
    let releases = listed.get("releases").unwrap().as_array().unwrap();
    assert_eq!(releases.len(), 1);
    assert_eq!(str_of(&releases[0], "commit"), commit);
    let packages = releases[0].get("packages").unwrap().as_array().unwrap();
    assert_eq!(str_of(&packages[0], "name"), "my_tool");

    // A job reads the tarball by its hash, and only a job that names it.
    let with_input = |hash: &str| {
        let Value::Object(mut members) = description() else {
            unreachable!()
        };
        members.push((
            "inputs".to_string(),
            Value::Array(vec![Value::object([
                ("name", Value::from("source.tar.gz")),
                ("url", Value::from(format!("archive:{hash}"))),
            ])]),
        ));
        c.admin(
            "POST",
            "/admin/v1/jobs",
            Some(Value::object([
                ("pool", Value::from("release")),
                ("os", Value::from("linux")),
                ("arch", Value::from("amd64")),
                ("description", Value::Object(members)),
            ])),
        )
    };
    assert_eq!(
        with_input(&"0".repeat(64)).0,
        400,
        "the archive holds no such tarball"
    );
    let (status, reply) = with_input(&hash);
    assert_eq!(status, 201, "{reply:?}");
    let reader = reply.get("job_id").unwrap().as_i64().unwrap();
    assert_eq!(c.claim(&session).unwrap().0, reader);
    let download = |job_id: i64| {
        c.call(
            &c.worker_url,
            "GET",
            &format!("/worker/v1/jobs/{job_id}/attempts/1/archive/{hash}"),
            Some(&session),
            None,
        )
    };
    let (status, bytes) = download(reader);
    assert_eq!((status, bytes.as_slice()), (200, &tarball[..]));
    assert_ne!(
        download(first).0,
        200,
        "that job is finished and never named it"
    );
}

#[test]
fn an_index_left_behind_is_written_at_start() {
    let key_path = std::env::temp_dir().join(format!("ros2ci-test-key-s-{}", std::process::id()));
    let key =
        ci_openpgp::SigningKey::generate("Test <test@example.invalid>", 1_795_000_000).unwrap();
    fs::write(&key_path, key.to_file_text()).unwrap();
    let Some(mut c) = Coordinator::start(&["--signing-key", key_path.to_str().unwrap()]) else {
        return;
    };
    let (status, reply) = c.admin(
        "POST",
        "/admin/v1/repositories",
        Some(Value::object([
            ("name", Value::from("test-apt")),
            ("format", Value::from("apt")),
            ("suite", Value::from("resolute")),
            ("version_suffix", Value::from("resolute")),
            ("architectures", Value::strings(["amd64"])),
            ("source_arch", Value::from("amd64")),
        ])),
    );
    assert_eq!(status, 201, "{reply:?}");
    // A coordinator that stopped after changing a stage's list and
    // before writing its index leaves the stage marked, and its index
    // behind. The top of the index is removed here to see it come back.
    let top = c
        .data_dir
        .join("repos/test-apt/testing/dists/resolute/InRelease");
    assert!(top.exists());
    c.stop();
    fs::remove_file(&top).unwrap();
    let config = ci_postgres::Config::parse(&c.database_url).unwrap();
    let mut database = ci_postgres::Connection::connect(&config).unwrap();
    database
        .batch("UPDATE repository_stages SET index_stale = true WHERE stage = 'testing'")
        .unwrap();
    drop(database);
    c.restart();
    assert!(top.exists(), "the index was not written at start");
    let (_, status) = c.admin("GET", "/admin/v1/repositories/test-apt", None);
    assert_eq!(str_of(&status, "name"), "test-apt");
    let _ = fs::remove_file(&key_path);
}

/// Answers the first request of a git fetch: the list of refs, with one
/// branch at the commit given.
fn serve_git_refs(commit: &'static str) -> String {
    use std::io::{Read, Write};
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let mut request = [0u8; 4096];
            let _ = stream.read(&mut request);
            let packet = |text: String| format!("{:04x}{text}", text.len() + 4);
            let body = [
                packet("# service=git-upload-pack\n".to_string()),
                "0000".to_string(),
                packet(format!("{commit} HEAD\0multi_ack\n")),
                packet(format!("{commit} refs/heads/main\n")),
                "0000".to_string(),
            ]
            .concat();
            let _ = stream.write_all(
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                )
                .as_bytes(),
            );
        }
    });
    format!("http://{address}/rosdistro.git")
}

#[test]
fn the_reconciler_takes_a_release_in_and_builds_it_in_order() {
    let key_path = std::env::temp_dir().join(format!("ros2ci-test-key-r-{}", std::process::id()));
    let key =
        ci_openpgp::SigningKey::generate("Test <test@example.invalid>", 1_795_000_000).unwrap();
    fs::write(&key_path, key.to_file_text()).unwrap();
    let repo_url = format!("http://127.0.0.1:{}", free_port());
    let store = Store::start();
    let Some(c) = Coordinator::start(&[
        "--signing-key",
        key_path.to_str().unwrap(),
        "--reconcile-interval-seconds",
        "1",
        "--repo-listen",
        repo_url.strip_prefix("http://").unwrap(),
        "--publish-url",
        &store.url,
        "--publish-interval-seconds",
        "1",
    ]) else {
        return;
    };
    let rosdistro_commit = "c0ffee0000000000000000000000000000000001";
    let source_commit = "5".repeat(40);
    let (status, reply) = c.admin(
        "POST",
        "/admin/v1/repositories",
        Some(Value::object([
            ("name", Value::from("test-apt")),
            ("format", Value::from("apt")),
            ("suite", Value::from("resolute")),
            ("version_suffix", Value::from("resolute")),
            ("architectures", Value::strings(["amd64"])),
            ("source_arch", Value::from("amd64")),
        ])),
    );
    assert_eq!(status, 201, "{reply:?}");

    let place = |job: &str| {
        format!(
            r#"{{"pool": "release", "os": "linux", "arch": "amd64",
                "job": {{"image": "registry.example/{job}", "command": ["run"], "timeout_seconds": 60}}}}"#
        )
    };
    let config = format!(
        r#"{{"rosdistro": "rolling", "rosdistro_repository": "{}", "rosdistro_branch": "main",
            "rosdistro_files": "https://files.example.invalid/rosdistro", "poll_seconds": 10,
            "build_retries": 0, "retry_backoff_seconds": 1,
            "check": {}, "archive": {},
            "targets": [{{"name": "ubuntu", "repository": "test-apt",
                          "repository_url": "http://repo.example.invalid/test-apt",
                          "platform": {{"os": "ubuntu", "version": "resolute"}},
                          "names": ["ros-rolling-{{name}}"],
                          "pool": "release", "os": "linux", "arch": "amd64",
                          "job": {{"image": "registry.example/build", "command": ["run"],
                                   "timeout_seconds": 60}}}}]}}"#,
        serve_git_refs(rosdistro_commit),
        place("check"),
        place("archive"),
    );
    // The settings, with or without a health gate for the one target.
    let configure = |gate: &str| {
        let config = config.replace(r#""names":"#, &format!(r#"{gate}"names":"#));
        let (status, reply) = c.admin(
            "PUT",
            "/admin/v1/reconciler",
            Some(ci_json::parse(&config).unwrap()),
        );
        assert_eq!(status, 200, "{reply:?}");
    };
    configure("");

    // The test is the worker. It takes whatever job comes next and
    // returns its id, attempt and parameters.
    let session = c.register("release", "linux", "amd64");
    let next_job = || {
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            let (status, reply) = c.worker("/worker/v1/claim", &session, Value::object::<&str>([]));
            assert_eq!(status, 200, "{reply:?}");
            let job = reply.get("job").unwrap();
            if !job.is_null() {
                let description = job.get("description").unwrap();
                return (
                    (
                        job.get("job_id").unwrap().as_i64().unwrap(),
                        job.get("attempt").unwrap().as_i64().unwrap(),
                    ),
                    description.get("parameters").unwrap().clone(),
                    description.clone(),
                );
            }
            assert!(Instant::now() < deadline, "the reconciler queued nothing");
            thread::sleep(Duration::from_millis(200));
        }
    };
    let finish_with = |job: (i64, i64), outcome: &str, files: &[(&str, &[u8])]| {
        let mut listed = Vec::new();
        for (path, data) in files {
            let target = format!(
                "/worker/v1/jobs/{}/attempts/{}/artifacts/{path}",
                job.0, job.1
            );
            assert_eq!(
                c.call(&c.worker_url, "PUT", &target, Some(&session), Some(data))
                    .0,
                200
            );
            listed.push(Value::object([
                ("path", Value::from(*path)),
                ("size", Value::Int(data.len() as i64)),
                ("sha256", Value::from(hex_encode(&sha256(data)))),
            ]));
        }
        assert_eq!(c.finish(&session, job, outcome, listed).0, 200);
    };
    let packages = r#"[{"name": "low", "path": "low", "version": "1.0.0", "build_type": "ament_cmake",
              "depends": ["cmake"], "test_depends": [], "groups": []},
            {"name": "high", "path": "high", "version": "1.0.0", "build_type": "ament_cmake",
              "depends": ["low", "cmake"], "test_depends": [], "groups": []}]"#;

    // The release check, for the commit the rosdistro's branch is at.
    let (job, parameters, _) = next_job();
    assert_eq!(str_of(&parameters, "job"), "release_check");
    assert_eq!(
        str_of(&parameters, "rosdistro_url"),
        format!("https://files.example.invalid/rosdistro/{rosdistro_commit}")
    );
    let results = format!(
        r#"{{"status": "success", "problems": [], "moved_tags": [], "releases": [
              {{"repository": "repo", "url": "https://example.invalid/repo.git", "version": "1.0.0",
                "tag": "1.0.0", "commit": "{source_commit}", "state": "new", "skipped": [],
                "packages": {packages}}}]}}"#
    );
    finish_with(job, "success", &[("results.json", results.as_bytes())]);

    // The source archive job for the one release.
    let (job, parameters, _) = next_job();
    assert_eq!(str_of(&parameters, "job"), "source_archive");
    assert_eq!(str_of(&parameters, "commit"), source_commit);
    let tarball = b"the source";
    let record = format!(
        r#"{{"repository": "repo", "url": "https://example.invalid/repo.git", "version": "1.0.0",
            "tag": "1.0.0", "commit": "{source_commit}", "sha256": "{}", "skipped": [],
            "packages": {packages}}}"#,
        hex_encode(&sha256(tarball))
    );
    finish_with(
        job,
        "success",
        &[
            ("source.tar.gz", tarball),
            ("record.json", record.as_bytes()),
        ],
    );

    let parameters_low_revision = std::cell::Cell::new(0);
    // A build job: the package it is for, its revision, and a package
    // that it "builds".
    let build = |expected: &str, outcome: &str| {
        let (job, parameters, description) = next_job();
        assert_eq!(str_of(&parameters, "package"), expected);
        let revision = parameters.get("revision").unwrap().as_i64().unwrap();
        let input = &description.get("inputs").unwrap().as_array().unwrap()[0];
        assert_eq!(
            str_of(input, "url"),
            format!("archive:{}", hex_encode(&sha256(tarball)))
        );
        if expected == "high" {
            // By the time this build was queued, the index a client
            // reads listed the build of "low" that it is to use.
            let (_, index) = c.call(
                &repo_url,
                "GET",
                "/test-apt/building/dists/resolute/main/binary-amd64/Packages",
                None,
                None,
            );
            let low = parameters_low_revision.get();
            assert!(
                String::from_utf8_lossy(&index)
                    .contains(&format!("Version: 1.0.0-{low}resolute\n")),
                "the index does not list revision {low} of low"
            );
        } else {
            parameters_low_revision.set(revision);
        }
        let metadata = format!(
            r#"{{"version": 1, "format": "deb", "packages": [{{"file": "packages/p.deb", "kind": "binary",
                "fields": [["Package", "ros-rolling-{expected}"], ["Version", "1.0.0-{revision}resolute"],
                           ["Architecture", "amd64"]]}}]}}"#
        );
        finish_with(
            job,
            outcome,
            &[
                ("packages/p.deb", expected.as_bytes()),
                ("repo-metadata.json", metadata.as_bytes()),
            ],
        );
        revision
    };
    // The packages of the distribution's target and, once the tools
    // have settings, the tools of theirs, in the order of their names.
    let states = || {
        let (_, status) = c.admin("GET", "/admin/v1/reconciler", None);
        let distribution = &status.get("distributions").unwrap().as_array().unwrap()[0];
        let tools = status.get("tools").filter(|tools| !tools.is_null());
        let mut states: Vec<String> = [Some(distribution), tools]
            .into_iter()
            .flatten()
            .flat_map(|of| {
                of.get("targets").unwrap().as_array().unwrap()[0]
                    .get("packages")
                    .unwrap()
                    .as_array()
                    .unwrap()
                    .to_vec()
            })
            .map(|p| {
                format!(
                    "{} {} {}",
                    str_of(&p, "package"),
                    str_of(&p, "state"),
                    p.get("revision").unwrap().as_i64().unwrap()
                )
            })
            .collect();
        states.sort();
        states
    };
    let wait_for = |wanted: &[&str]| {
        let deadline = Instant::now() + Duration::from_secs(60);
        while states() != wanted {
            assert!(Instant::now() < deadline, "the packages are {:?}", states());
            thread::sleep(Duration::from_millis(200));
        }
    };

    // What a stage lists, as a client reads it from the index: each
    // package with its rebuild counter.
    let stage = |stage: &str| -> Vec<String> {
        let (status, index) = c.call(
            &repo_url,
            "GET",
            &format!("/test-apt/{stage}/dists/resolute/main/binary-amd64/Packages"),
            None,
            None,
        );
        assert_eq!(status, 200);
        let index = String::from_utf8(index).unwrap();
        let mut listed = Vec::new();
        for line in index.lines() {
            if let Some(name) = line.strip_prefix("Package: ros-rolling-") {
                listed.push(name.to_string());
            } else if let Some(version) = line.strip_prefix("Version: 1.0.0-") {
                let counter = version.strip_suffix("resolute").unwrap();
                listed.last_mut().unwrap().push_str(&format!(" {counter}"));
            }
        }
        listed.sort();
        listed
    };
    let wait_for_stage = |name: &str, wanted: &[&str]| {
        let deadline = Instant::now() + Duration::from_secs(60);
        while stage(name) != wanted {
            assert!(Instant::now() < deadline, "{name} lists {:?}", stage(name));
            thread::sleep(Duration::from_millis(200));
        }
    };
    let testing_status = || {
        let (_, status) = c.admin("GET", "/admin/v1/reconciler", None);
        let distribution = &status.get("distributions").unwrap().as_array().unwrap()[0];
        let target = &distribution.get("targets").unwrap().as_array().unwrap()[0];
        str_of(target.get("testing").unwrap(), "status").to_string()
    };
    let wait_for_testing_status = |start: &str| {
        let deadline = Instant::now() + Duration::from_secs(60);
        while !testing_status().starts_with(start) {
            assert!(Instant::now() < deadline, "testing: {}", testing_status());
            thread::sleep(Duration::from_millis(200));
        }
    };
    // Whether the package file of a build is still stored and served.
    let served = |package: &str, counter: i64| {
        let path =
            format!("/test-apt/testing/pool/amd64/rolling.{package}/1.0.0-{counter}resolute/p.deb");
        c.call(&repo_url, "GET", &path, None, None).0 == 200
    };

    // Files are removed just after the index that no longer names them
    // is in place.
    let wait_until_gone = |package: &str, counter: i64| {
        let deadline = Instant::now() + Duration::from_secs(60);
        while served(package, counter) {
            assert!(
                Instant::now() < deadline,
                "{package} {counter} is still served"
            );
            thread::sleep(Duration::from_millis(200));
        }
    };

    // "low" first, and "high" only once "low" is published.
    assert_eq!(build("low", "success"), 1);
    // Nothing reaches testing while a build of the target is queued.
    wait_for_testing_status("waiting for 1 builds that are queued or running");
    assert!(stage("testing").is_empty());
    assert_eq!(build("high", "success"), 1);
    wait_for(&["high up_to_date 1", "low up_to_date 1"]);
    // With nothing left to build, testing gets both. Main gets nothing.
    wait_for_stage("testing", &["high 1", "low 1"]);
    assert!(stage("main").is_empty());
    // Nothing more is queued once everything is up to date.
    thread::sleep(Duration::from_secs(3));
    let (_, reply) = c.worker("/worker/v1/claim", &session, Value::object::<&str>([]));
    assert!(reply.get("job").unwrap().is_null());

    // A rebuild of "low" takes "high" with it, each with the next counter.
    let rebuild_low = || {
        let (status, reply) = c.admin(
            "POST",
            "/admin/v1/reconciler/rebuild",
            Some(Value::object([("package", Value::from("low"))])),
        );
        assert_eq!(status, 200, "{reply:?}");
    };
    rebuild_low();
    assert_eq!(build("low", "success"), 2);
    // Building has the new "low" beside a "high" that was built against
    // the old one. Testing still has the pair that belongs together.
    wait_for_stage("building", &["high 1", "low 2"]);
    assert_eq!(stage("testing"), ["high 1", "low 1"]);
    assert_eq!(build("high", "success"), 2);
    wait_for(&["high up_to_date 2", "low up_to_date 2"]);
    // Then both move at once, and the builds nothing lists are removed.
    wait_for_stage("testing", &["high 2", "low 2"]);
    assert!(served("low", 2) && served("high", 2));
    wait_until_gone("low", 1);
    wait_until_gone("high", 1);

    // A build that fails, with no retries allowed, stays failed, and
    // what depends on it waits. What was published stays published, and
    // stays in testing.
    rebuild_low();
    assert_eq!(build("low", "build_failure"), 3);
    wait_for(&["high blocked 2", "low failed 3"]);
    let (_, status) = c.admin("GET", "/admin/v1/repositories/test-apt", None);
    let published: Vec<i64> = status
        .get("builds")
        .unwrap()
        .as_array()
        .unwrap()
        .iter()
        .map(|b| b.get("revision").unwrap().as_i64().unwrap())
        .collect();
    assert_eq!(published, [2, 2]);
    wait_for_testing_status("lists all 2 packages");
    assert_eq!(stage("testing"), ["high 2", "low 2"]);

    // "low" is built again and "high" cannot be built against it. What
    // is published of "high" does not belong beside the new "low", so
    // the consistent set is "low" alone. A health gate that needs "high"
    // keeps testing as it is.
    configure(r#""health_gate": {"packages": ["high"]}, "#);
    rebuild_low();
    assert_eq!(build("low", "success"), 4);
    assert_eq!(build("high", "build_failure"), 3);
    wait_for(&["high failed 3", "low up_to_date 4"]);
    wait_for_testing_status("not promoted: the health gate needs high");
    assert_eq!(stage("building"), ["high 2", "low 4"]);
    assert_eq!(stage("testing"), ["high 2", "low 2"]);
    // What testing lists is still stored, though building moved on.
    assert!(served("low", 2));

    // A held stage is not promoted either, gate or no gate.
    let hold = |held: bool| {
        let (status, reply) = c.admin(
            "POST",
            "/admin/v1/reconciler/targets/ubuntu/hold",
            Some(Value::object([
                ("held", Value::Bool(held)),
                ("reason", Value::from("looking at something")),
            ])),
        );
        assert_eq!(status, 200, "{reply:?}");
    };
    hold(true);
    configure("");
    wait_for_testing_status("held by ");
    assert!(testing_status().ends_with(": looking at something"));
    assert_eq!(stage("testing"), ["high 2", "low 2"]);
    // Without the gate and the hold, "high" leaves testing.
    hold(false);
    wait_for_stage("testing", &["low 4"]);
    wait_for_testing_status("lists 1 of 2 packages; not high");
    // The "low" that testing listed is removed now. The "high" that
    // building still lists is not.
    wait_until_gone("low", 2);
    assert!(served("high", 2));

    // Main is changed only when asked. Asking without a mark shows what
    // would change and changes nothing.
    let promote = |body: Value| c.admin("POST", "/admin/v1/promotions", Some(body));
    let (status, shown) = promote(Value::object::<&str>([]));
    assert_eq!(status, 200, "{shown:?}");
    assert_eq!(shown.get("promoted").unwrap().as_bool(), Some(false));
    let target = &shown.get("targets").unwrap().as_array().unwrap()[0];
    assert_eq!(str_of(target, "target"), "ubuntu");
    let added = target.get("added").unwrap().as_array().unwrap();
    assert_eq!(added.len(), 1);
    assert_eq!(added[0].as_str(), Some("rolling.low 1.0.0-4"));
    assert!(stage("main").is_empty());
    let mark = |shown: &Value| Value::from(str_of(shown, "mark"));
    let (status, reply) = promote(Value::object([("mark", Value::from("0".repeat(64)))]));
    assert_eq!(status, 409, "{reply:?}");
    let (status, reply) = promote(Value::object([("mark", mark(&shown))]));
    assert_eq!(status, 200, "{reply:?}");
    let first_record = reply.get("record").unwrap().as_i64().unwrap();
    assert_eq!(stage("main"), ["low 4"]);
    // The same again has nothing to do, and says so.
    let (_, shown) = promote(Value::object::<&str>([]));
    assert_eq!(shown.get("changes").unwrap().as_i64(), Some(0));
    assert_eq!(promote(Value::object([("mark", mark(&shown))])).0, 409);

    // Both are built again, testing follows, and main is promoted again.
    rebuild_low();
    assert_eq!(build("low", "success"), 5);
    assert_eq!(build("high", "success"), 4);
    wait_for_stage("testing", &["high 4", "low 5"]);
    assert_eq!(stage("main"), ["low 4"]);
    let (_, shown) = promote(Value::object::<&str>([]));
    // A mark goes stale when testing changes after it was shown.
    rebuild_low();
    assert_eq!(build("low", "success"), 6);
    assert_eq!(build("high", "success"), 5);
    wait_for_stage("testing", &["high 5", "low 6"]);
    let (status, reply) = promote(Value::object([("mark", mark(&shown))]));
    assert_eq!(status, 409, "{reply:?}");
    assert_eq!(stage("main"), ["low 4"]);
    let (_, shown) = promote(Value::object::<&str>([]));
    let (status, reply) = promote(Value::object([("mark", mark(&shown))]));
    assert_eq!(status, 200, "{reply:?}");
    let second_record = reply.get("record").unwrap().as_i64().unwrap();
    assert_eq!(stage("main"), ["high 5", "low 6"]);
    // Nothing lists the "low" of the first record any more, and it is
    // kept, so that main can be set back. What was never in main and is
    // in no stage is gone.
    assert!(served("low", 4));
    assert!(!served("low", 5) && !served("high", 4));

    // Main is set back to the first record, which is recorded too.
    let back = |extra: Option<Value>| {
        let mut body = vec![("to", Value::Int(first_record))];
        body.extend(extra.map(|mark| ("mark", mark)));
        promote(Value::object(body))
    };
    let (status, shown) = back(None);
    assert_eq!(status, 200, "{shown:?}");
    let target = &shown.get("targets").unwrap().as_array().unwrap()[0];
    assert_eq!(
        target.get("updated").unwrap().as_array().unwrap()[0].as_str(),
        Some("rolling.low 1.0.0-6 -> 1.0.0-4")
    );
    assert_eq!(
        target.get("removed").unwrap().as_array().unwrap()[0].as_str(),
        Some("rolling.high 1.0.0-5")
    );
    let (status, reply) = back(Some(mark(&shown)));
    assert_eq!(status, 200, "{reply:?}");
    assert_eq!(stage("main"), ["low 4"]);
    assert_eq!(stage("testing"), ["high 5", "low 6"]);
    let (_, records) = c.admin("GET", "/admin/v1/promotions/stages/main", None);
    let records = records.get("promotions").unwrap().as_array().unwrap();
    assert_eq!(records.len(), 3);
    assert_eq!(str_of(&records[0], "kind"), "set_back");
    assert_eq!(
        records[0].get("set_back_to").unwrap().as_i64(),
        Some(first_record)
    );
    assert_eq!(
        records[1].get("record").unwrap().as_i64(),
        Some(second_record)
    );
    assert!(!str_of(&records[2], "admin").is_empty());
    let (_, record) = c.admin(
        "GET",
        &format!("/admin/v1/promotions/{second_record}"),
        None,
    );
    let listed = record.get("builds").unwrap().as_array().unwrap();
    assert_eq!(listed.len(), 2);
    assert!(listed
        .iter()
        .all(|build| build.get("stored").unwrap().as_bool() == Some(true)));
    assert_eq!(back(Some(Value::from("0".repeat(64)))).0, 409);
    assert_eq!(
        promote(Value::object([("to", Value::Int(999_999))])).0,
        404,
        "no such record"
    );

    // What the site reads says the same: each package with its state
    // and what each stage lists, and main's last record.
    let entry = |document: &Value, package: &str| -> Option<Vec<Value>> {
        let packages = document.get("packages")?.as_array()?;
        let found = packages
            .iter()
            .find(|p| p.as_array().unwrap()[0].as_str() == Some(package))?;
        Some(found.as_array()?[1].as_array()?[0].as_array()?.to_vec())
    };
    let document = store.wait_for("the distribution as main was set back", |store| {
        store.json("data/distributions/rolling.json").filter(|d| {
            d.get("main")
                .is_some_and(|main| str_of(main, "kind") == "set_back")
        })
    });
    let low = entry(&document, "low").unwrap();
    assert_eq!(low[0].as_str(), Some("up_to_date"));
    assert_eq!((low[1].as_str(), low[2].as_i64()), (Some("1.0.0"), Some(6)));
    assert_eq!(low[5].as_str(), Some("1.0.0-6"), "building");
    assert_eq!(low[6].as_i64(), Some(1), "testing lists what building does");
    assert_eq!(low[7].as_str(), Some("1.0.0-4"), "main was set back");
    let high = entry(&document, "high").unwrap();
    assert_eq!(high[5].as_str(), Some("1.0.0-5"));
    assert_eq!(high[6].as_i64(), Some(1));
    assert!(high[7].is_null(), "main does not list it");
    let target = &document.get("targets").unwrap().as_array().unwrap()[0];
    assert_eq!(
        target
            .get("counts")
            .unwrap()
            .get("up_to_date")
            .unwrap()
            .as_i64(),
        Some(2)
    );
    assert!(str_of(target.get("testing").unwrap(), "status").starts_with("lists all 2"));
    let main = document.get("main").unwrap();
    assert_eq!(str_of(main, "kind"), "set_back");
    let overview = store.json("data/overview.json").unwrap();
    let summary = &overview.get("distributions").unwrap().as_array().unwrap()[0];
    assert_eq!(str_of(summary, "name"), "rolling");
    assert!(summary.get("packages").is_none(), "the overview is short");

    // A build that waits in the queue is taken out of it when something
    // it depends on stops being up to date: "high" is queued against the
    // new "low", and then "low" is to be built once more.
    rebuild_low();
    assert_eq!(build("low", "success"), 7);
    wait_for(&["high queued 6", "low up_to_date 7"]);
    rebuild_low();
    wait_for(&["high blocked 6", "low queued 8"]);
    // The next job is "low", not the build of "high" that was queued
    // before it; "high" is built after, against that "low".
    assert_eq!(build("low", "success"), 8);
    assert_eq!(build("high", "success"), 7);
    wait_for(&["high up_to_date 7", "low up_to_date 8"]);

    // A build that failed and has no retries left is tried again once
    // the longer interval for failed builds is over, with nothing asked.
    let often = config.replace(
        r#""build_retries": 0,"#,
        r#""build_retries": 0, "failed_retry_seconds": 2,"#,
    );
    let (status, reply) = c.admin(
        "PUT",
        "/admin/v1/reconciler",
        Some(ci_json::parse(&often).unwrap()),
    );
    assert_eq!(status, 200, "{reply:?}");
    rebuild_low();
    assert_eq!(build("low", "build_failure"), 9);
    assert_eq!(build("low", "success"), 10);
    assert_eq!(build("high", "success"), 8);
    wait_for(&["high up_to_date 8", "low up_to_date 10"]);

    // Tool packages: a rosdistro's tools are checked before its
    // releases, where none of them is needed, archived, built where the
    // tools are built and published under the versions their packages
    // carry. The release check comes after that, and is told where the
    // tools it runs with are.
    // The tools are no distribution's: they have settings of their
    // own, with a target of their own in the same repository.
    let with_tools = often.replace(
        r#""check": {"#,
        r#""check": {"repository_url": "http://repo.example.invalid/test-apt/building", "#,
    );
    assert!(with_tools.contains("repo.example.invalid"));
    let (status, reply) = c.admin(
        "PUT",
        "/admin/v1/reconciler",
        Some(ci_json::parse(&with_tools).unwrap()),
    );
    assert_eq!(status, 200, "{reply:?}");
    let tools_settings = format!(
        r#"{{"kind": "tools", "rosdistro_repository": "{}", "rosdistro_branch": "main",
            "rosdistro_files": "https://files.example.invalid/rosdistro", "poll_seconds": 10,
            "build_retries": 0, "retry_backoff_seconds": 1,
            "tools": {{"check": {}, "deb": {}}},
            "targets": [{{"name": "tools-ubuntu", "repository": "test-apt",
                          "repository_url": "http://repo.example.invalid/test-apt",
                          "platform": {{"os": "ubuntu", "version": "resolute"}},
                          "pool": "release", "os": "linux", "arch": "amd64",
                          "job": {{"image": "registry.example/tools", "command": ["run"],
                                   "timeout_seconds": 60}}}}]}}"#,
        str_of(&ci_json::parse(&often).unwrap(), "rosdistro_repository"),
        place("tools-check"),
        place("tools")
    );
    let (status, reply) = c.admin(
        "PUT",
        "/admin/v1/reconciler",
        Some(ci_json::parse(&tools_settings).unwrap()),
    );
    assert_eq!(status, 200, "{reply:?}");
    let (status, reply) = c.admin("POST", "/admin/v1/reconciler/intake", None);
    assert_eq!(status, 200, "{reply:?}");
    let (job, parameters, description) = next_job();
    assert_eq!(str_of(&parameters, "job"), "tools_check");
    assert_eq!(
        str_of(&description, "image"),
        "registry.example/tools-check"
    );
    assert!(parameters
        .get("archived_tools")
        .unwrap()
        .as_array()
        .unwrap()
        .is_empty());
    let tool_commit = "7".repeat(40);
    let tool_packages = r#"[{"name": "python3-a-tool", "version": "1.1.1-100", "section": "a_tool",
               "depends": ["python3-a-tool-modules", "python3-yaml"]},
              {"name": "python3-a-tool-modules", "version": "1.1.1-1", "section": "a_tool_modules",
               "depends": []}]"#;
    let tool = format!(
        r#""name": "a-tool", "url": "https://example.invalid/a_tool.git", "version": "1.1.1",
           "tag": "1.1.1", "commit": "{tool_commit}", "debian_version": "100",
           "upstream_version_suffix": null, "packages": {tool_packages}"#
    );
    // A second tool, which needs a package of the first.
    let second = format!(
        r#""name": "b-tool", "url": "https://example.invalid/b_tool.git", "version": "2.0.0",
           "tag": "2.0.0", "commit": "{tool_commit}", "debian_version": null,
           "upstream_version_suffix": null, "packages": [{{"name": "python3-b-tool",
           "version": "2.0.0-1", "section": "b-tool", "depends": ["python3-a-tool"]}}]"#
    );
    // A third, which is built as an RPM from a spec. Nothing here
    // builds those, so it is archived and then left alone.
    let third = format!(
        r#""name": "c-macros", "url": "https://example.invalid/c.git", "version": "0.14.4",
           "tag": "0.14.4", "commit": "{tool_commit}", "debian_version": null,
           "upstream_version_suffix": null, "spec": "Name: c-rpm-macros\nVersion: 0.14.4\n",
           "packages": [{{"name": "c-rpm-macros", "version": "0.14.4-0.1", "section": "spec",
           "depends": [], "dist": true}}]"#
    );
    // And a binary: a package file that is fetched, not built.
    let fetched = format!(
        r#"{{"name": "a-binary-lib", "version": "3.0.0-1~b+c-1x", "architecture": "amd64",
            "url": "http://files.example.invalid/pool/a-binary-lib_3.0.0-1~b+c-1x_amd64.deb",
            "sha256": "{}"}}"#,
        hex_encode(&sha256(b"binary"))
    );
    let results = format!(
        r#"{{"status": "success", "problems": [], "moved_tool_tags": [],
            "tools": [{{{tool}, "state": "new"}}, {{{second}, "state": "new"}},
                      {{{third}, "state": "new"}}],
            "binaries": [{{"name": "a-binary", "version": "3.0.0", "packages": [{fetched}]}}]}}"#
    );
    finish_with(job, "success", &[("results.json", results.as_bytes())]);

    let (job, parameters, _) = next_job();
    assert_eq!(str_of(&parameters, "job"), "tool_archive");
    assert_eq!(str_of(&parameters, "name"), "a-tool");
    assert_eq!(str_of(&parameters, "commit"), tool_commit);
    // What the entry says about versions is passed on; what it leaves
    // unsaid is not.
    assert_eq!(str_of(&parameters, "debian_version"), "100");
    assert!(parameters.get("upstream_version_suffix").is_none());
    let tool_tarball = b"the tool";
    let record = format!(
        r#"{{"kind": "tool", {tool}, "sha256": "{}", "size": 8}}"#,
        hex_encode(&sha256(tool_tarball))
    );
    finish_with(
        job,
        "success",
        &[
            ("source.tar.gz", tool_tarball),
            ("record.json", record.as_bytes()),
        ],
    );

    let (job, parameters, _) = next_job();
    assert_eq!(str_of(&parameters, "job"), "tool_archive");
    assert_eq!(str_of(&parameters, "name"), "b-tool");
    let second_tarball = b"the second tool";
    let record = format!(
        r#"{{"kind": "tool", {second}, "sha256": "{}", "size": 15}}"#,
        hex_encode(&sha256(second_tarball))
    );
    finish_with(
        job,
        "success",
        &[
            ("source.tar.gz", second_tarball),
            ("record.json", record.as_bytes()),
        ],
    );

    let (job, parameters, _) = next_job();
    assert_eq!(str_of(&parameters, "job"), "tool_archive");
    assert_eq!(str_of(&parameters, "name"), "c-macros");
    assert!(str_of(&parameters, "spec").starts_with("Name: c-rpm-macros\n"));
    let third_tarball = b"the third tool";
    let record = format!(
        r#"{{"kind": "tool", {third}, "sha256": "{}", "size": 14}}"#,
        hex_encode(&sha256(third_tarball))
    );
    finish_with(
        job,
        "success",
        &[
            ("source.tar.gz", third_tarball),
            ("record.json", record.as_bytes()),
        ],
    );

    // The binary: the same job is told what to fetch, and gets no
    // source. What it hands over is published as a build's packages are.
    let (job, parameters, description) = next_job();
    assert_eq!(str_of(&parameters, "project"), "a-binary");
    let fetch = parameters.get("fetch").unwrap().as_array().unwrap();
    assert_eq!(fetch.len(), 1);
    assert!(str_of(&fetch[0], "url").ends_with("_amd64.deb"));
    assert_eq!(str_of(&fetch[0], "sha256"), hex_encode(&sha256(b"binary")));
    assert!(description
        .get("inputs")
        .unwrap()
        .as_array()
        .unwrap()
        .is_empty());
    let metadata = r#"{"version": 1, "format": "deb", "packages": [
        {"file": "packages/a-binary-lib_3.0.0-1~b+c-1x_amd64.deb", "kind": "binary",
         "fields": [["Package", "a-binary-lib"], ["Version", "3.0.0-1~b+c-1x"],
                    ["Architecture", "amd64"]]}]}"#;
    finish_with(
        job,
        "success",
        &[
            ("packages/a-binary-lib_3.0.0-1~b+c-1x_amd64.deb", b"binary"),
            ("repo-metadata.json", metadata.as_bytes()),
        ],
    );

    // The build of the tool: where tools are built, from its tarball,
    // told which packages it must leave.
    let (job, parameters, description) = next_job();
    assert_eq!(str_of(&parameters, "project"), "a-tool");
    assert_eq!(str_of(&parameters, "version"), "1.1.1");
    assert_eq!(str_of(&parameters, "debian_version"), "100");
    assert!(parameters.get("upstream_version_suffix").is_none());
    assert_eq!(str_of(&description, "image"), "registry.example/tools");
    let expected = parameters.get("packages").unwrap().as_array().unwrap();
    assert_eq!(expected.len(), 2);
    assert_eq!(str_of(&expected[0], "version"), "1.1.1-100");
    let input = &description.get("inputs").unwrap().as_array().unwrap()[0];
    assert_eq!(
        str_of(input, "url"),
        format!("archive:{}", hex_encode(&sha256(tool_tarball)))
    );
    let metadata = r#"{"version": 1, "format": "deb", "packages": [
        {"file": "packages/python3-a-tool_1.1.1-100_all.deb", "kind": "binary",
         "fields": [["Package", "python3-a-tool"], ["Version", "1.1.1-100"], ["Architecture", "all"]]},
        {"file": "packages/python3-a-tool-modules_1.1.1-1_all.deb", "kind": "binary",
         "fields": [["Package", "python3-a-tool-modules"], ["Version", "1.1.1-1"],
                    ["Architecture", "all"]]}]}"#;
    finish_with(
        job,
        "success",
        &[
            ("packages/python3-a-tool_1.1.1-100_all.deb", b"tool"),
            (
                "packages/python3-a-tool-modules_1.1.1-1_all.deb",
                b"modules",
            ),
            ("repo-metadata.json", metadata.as_bytes()),
        ],
    );
    // The second tool is built once the first is published, and is
    // published as built against it.
    let (job, parameters, _) = next_job();
    assert_eq!(str_of(&parameters, "project"), "b-tool");
    let metadata = r#"{"version": 1, "format": "deb", "packages": [
        {"file": "packages/python3-b-tool_2.0.0-1_all.deb", "kind": "binary",
         "fields": [["Package", "python3-b-tool"], ["Version", "2.0.0-1"], ["Architecture", "all"]]}]}"#;
    finish_with(
        job,
        "success",
        &[
            ("packages/python3-b-tool_2.0.0-1_all.deb", b"second"),
            ("repo-metadata.json", metadata.as_bytes()),
        ],
    );
    wait_for(&[
        "a-binary up_to_date 1",
        "a-tool up_to_date 1",
        "b-tool up_to_date 1",
        "high up_to_date 8",
        "low up_to_date 10",
    ]);
    // Only now, with the tools built, are the commit's releases checked:
    // by a job that is told where to install its tools from, and
    // nothing of the tools.
    let (job, parameters, description) = next_job();
    assert_eq!(str_of(&parameters, "job"), "release_check");
    assert_eq!(str_of(&description, "image"), "registry.example/check");
    assert!(parameters.get("archived_tools").is_none());
    let repositories = parameters.get("repositories").unwrap().as_array().unwrap();
    assert_eq!(
        str_of(&repositories[0], "url"),
        "http://repo.example.invalid/test-apt/building"
    );
    assert!(str_of(&repositories[0], "key").starts_with("-----BEGIN PGP PUBLIC KEY BLOCK-----"));
    let results = format!(
        r#"{{"status": "success", "problems": [], "moved_tags": [], "releases": [
              {{"repository": "repo", "url": "https://example.invalid/repo.git", "version": "1.0.0",
                "tag": "1.0.0", "commit": "{source_commit}", "state": "archived", "skipped": [],
                "packages": {packages}}}]}}"#
    );
    finish_with(job, "success", &[("results.json", results.as_bytes())]);
    wait_for(&[
        "a-binary up_to_date 1",
        "a-tool up_to_date 1",
        "b-tool up_to_date 1",
        "high up_to_date 8",
        "low up_to_date 10",
    ]);
    // Its packages are listed under their own versions, beside the ROS
    // packages, and reach testing with them.
    let listed = |stage: &str| {
        let path = format!("/test-apt/{stage}/dists/resolute/main/binary-amd64/Packages");
        String::from_utf8(c.call(&repo_url, "GET", &path, None, None).1).unwrap()
    };
    let has_tool = |index: &str| {
        index.contains("Package: python3-a-tool\nVersion: 1.1.1-100\nArchitecture: all\n")
            && index.contains("Package: python3-a-tool-modules\nVersion: 1.1.1-1\n")
            && index.contains("Package: python3-b-tool\nVersion: 2.0.0-1\n")
            && index
                .contains("Package: a-binary-lib\nVersion: 3.0.0-1~b+c-1x\nArchitecture: amd64\n")
    };
    assert!(has_tool(&listed("building")), "{}", listed("building"));
    let deadline = Instant::now() + Duration::from_secs(60);
    while !has_tool(&listed("testing")) {
        assert!(Instant::now() < deadline, "testing: {}", listed("testing"));
        thread::sleep(Duration::from_millis(200));
    }
    assert!(listed("testing").contains("Package: ros-rolling-high\n"));
    // The tools are not packages of the distribution: they are on a
    // target of their own, and each target's testing is its own.
    let (_, status) = c.admin("GET", "/admin/v1/reconciler", None);
    let distribution = &status.get("distributions").unwrap().as_array().unwrap()[0];
    let target = &distribution.get("targets").unwrap().as_array().unwrap()[0];
    let tools_target = &status
        .get("tools")
        .unwrap()
        .get("targets")
        .unwrap()
        .as_array()
        .unwrap()[0];
    let up_to_date = |target: &Value, counts: &str| {
        target
            .get(counts)
            .and_then(|counts| counts.get("up_to_date"))
            .and_then(Value::as_i64)
    };
    assert_eq!(up_to_date(target, "counts"), Some(2), "{target:?}");
    assert_eq!(up_to_date(target, "tool_counts"), None, "{target:?}");
    assert_eq!(str_of(tools_target, "name"), "tools-ubuntu");
    assert_eq!(up_to_date(tools_target, "tool_counts"), Some(3));
    assert_eq!(up_to_date(tools_target, "counts"), None);
    let testing = |target: &Value| str_of(target.get("testing").unwrap(), "status").to_string();
    assert_eq!(testing(target), "lists all 2 packages");
    assert_eq!(testing(tools_target), "lists all 3 tools");
    // A tool is not rebuilt as a package of a distribution is, but by
    // itself: one new job builds it again, and it is published under the
    // next rebuild counter.
    let rebuild =
        |path: &str, body: &str| c.admin("POST", path, Some(ci_json::parse(body).unwrap()));
    let (status, reply) = rebuild("/admin/v1/reconciler/rebuild", r#"{"package": "b-tool"}"#);
    assert_eq!(status, 400, "{reply:?}");
    let (status, _) = rebuild("/admin/v1/reconciler/tools/rebuild", r#"{"tool": "low"}"#);
    assert_eq!(status, 404, "a package is not a tool");
    let (status, reply) = rebuild(
        "/admin/v1/reconciler/tools/rebuild",
        r#"{"tool": "a-tool"}"#,
    );
    assert_eq!(status, 200, "{reply:?}");
    assert_eq!(reply.get("targets").and_then(Value::as_i64), Some(1));
    // It is a new job: the one that built it before has finished.
    let (again, parameters, _) = next_job();
    assert_eq!(str_of(&parameters, "project"), "a-tool");
    let a_tool = r#"{"version": 1, "format": "deb", "packages": [
        {"file": "packages/python3-a-tool_1.1.1-100_all.deb", "kind": "binary",
         "fields": [["Package", "python3-a-tool"], ["Version", "1.1.1-100"], ["Architecture", "all"]]},
        {"file": "packages/python3-a-tool-modules_1.1.1-1_all.deb", "kind": "binary",
         "fields": [["Package", "python3-a-tool-modules"], ["Version", "1.1.1-1"],
                    ["Architecture", "all"]]}]}"#;
    finish_with(
        again,
        "success",
        &[
            ("packages/python3-a-tool_1.1.1-100_all.deb", b"tool, again"),
            (
                "packages/python3-a-tool-modules_1.1.1-1_all.deb",
                b"modules, again",
            ),
            ("repo-metadata.json", a_tool.as_bytes()),
        ],
    );
    // The tool that is built against it is built again too, by a new
    // job of its own, and not published again from its old one.
    let (again, parameters, _) = next_job();
    assert_eq!(str_of(&parameters, "project"), "b-tool");
    finish_with(
        again,
        "success",
        &[
            ("packages/python3-b-tool_2.0.0-1_all.deb", b"second, again"),
            ("repo-metadata.json", metadata.as_bytes()),
        ],
    );
    wait_for(&[
        "a-binary up_to_date 1",
        "a-tool up_to_date 2",
        "b-tool up_to_date 2",
        "high up_to_date 8",
        "low up_to_date 10",
    ]);
    // Nothing more is queued: the tool is built once.
    thread::sleep(Duration::from_secs(3));
    let (_, reply) = c.worker("/worker/v1/claim", &session, Value::object::<&str>([]));
    assert!(reply.get("job").unwrap().is_null());
    let _ = fs::remove_file(&key_path);
}

/// Storage that speaks enough of the S3 API for the coordinator to
/// publish into: it keeps what is put, and checks that each request is
/// signed with the test key and that its body is what the request says.
struct Store {
    /// The address with the bucket and folder, as `--publish-url` takes it.
    url: String,
    objects: Arc<Mutex<BTreeMap<String, Stored>>>,
    /// While set, every request is refused.
    failing: Arc<AtomicBool>,
    /// Every change in the order it was made: the method, or COPY, and
    /// the object.
    changes: Arc<Mutex<Vec<(String, String)>>>,
}

#[derive(Clone)]
struct Stored {
    body: Vec<u8>,
    content_type: String,
    cache_control: String,
    /// How many times the object was put.
    puts: usize,
}

impl Store {
    fn start() -> Store {
        use ci_http::server::Response;
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!(
            "http://127.0.0.1:{}/bucket/site",
            listener.local_addr().unwrap().port()
        );
        let objects: Arc<Mutex<BTreeMap<String, Stored>>> = Arc::default();
        let failing = Arc::new(AtomicBool::new(false));
        let (kept, refuse) = (Arc::clone(&objects), Arc::clone(&failing));
        let changes: Arc<Mutex<Vec<(String, String)>>> = Arc::default();
        let made = Arc::clone(&changes);
        thread::spawn(move || {
            ci_http::server::serve(listener, 8, Ok, move |request| {
                if refuse.load(Ordering::SeqCst) {
                    return Response::text(503, "the store is failing");
                }
                let Some(key) = request.path.strip_prefix("/bucket/site/") else {
                    return Response::text(404, "no such bucket");
                };
                let key = key.to_string();
                let signed = request.header("authorization").is_some_and(|value| {
                    value.starts_with("AWS4-HMAC-SHA256 Credential=test-key/")
                });
                let stated = request
                    .header("x-amz-content-sha256")
                    .unwrap_or("")
                    .to_string();
                let header = |name: &str| request.header(name).unwrap_or("").to_string();
                let (content_type, cache_control) =
                    (header("content-type"), header("cache-control"));
                if request.method == "DELETE" && signed {
                    kept.lock().unwrap().remove(&key);
                    made.lock().unwrap().push(("DELETE".to_string(), key));
                    return Response::empty(204);
                }
                let source = header("x-amz-copy-source");
                let Ok(Some(body)) = request.body_bytes(64 << 20) else {
                    return Response::text(400, "no body");
                };
                if request.method != "PUT" || !signed || stated != hex_encode(&sha256(&body)) {
                    return Response::text(403, "not a signed put of this body");
                }
                let mut kept = kept.lock().unwrap();
                if !source.is_empty() {
                    let from = source.strip_prefix("/bucket/site/").unwrap_or("");
                    let Some(copy) = kept.get(from).cloned() else {
                        return Response::text(404, "nothing to copy");
                    };
                    kept.insert(key.clone(), Stored { puts: 1, ..copy });
                    made.lock().unwrap().push(("COPY".to_string(), key));
                    return Response::text(200, "<CopyObjectResult/>");
                }
                made.lock().unwrap().push(("PUT".to_string(), key.clone()));
                let puts = kept.get(&key).map_or(0, |stored| stored.puts) + 1;
                kept.insert(
                    key,
                    Stored {
                        body,
                        content_type,
                        cache_control,
                        puts,
                    },
                );
                Response::empty(200)
            })
        });
        Store {
            url,
            objects,
            failing,
            changes,
        }
    }

    fn stored(&self, key: &str) -> Option<Stored> {
        self.objects.lock().unwrap().get(key).cloned()
    }

    fn body(&self, key: &str) -> Option<Vec<u8>> {
        self.stored(key).map(|stored| stored.body)
    }

    fn json(&self, key: &str) -> Option<Value> {
        self.body(key).map(|body| {
            ci_json::parse_bytes(&body).unwrap_or_else(|e| panic!("{key} is not JSON: {e}"))
        })
    }

    fn keys(&self) -> Vec<String> {
        self.objects.lock().unwrap().keys().cloned().collect()
    }

    /// Waits until `look` finds what it looks for, and returns it.
    fn wait_for<T>(&self, what: &str, look: impl Fn(&Store) -> Option<T>) -> T {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            if let Some(found) = look(self) {
                return found;
            }
            assert!(
                Instant::now() < deadline,
                "never published: {what}; the store holds {:?}",
                self.keys()
            );
            thread::sleep(Duration::from_millis(100));
        }
    }

    /// Waits for a job's record to say what `test` wants.
    fn job(&self, job_id: i64, what: &str, test: impl Fn(&Value) -> bool) -> Value {
        self.wait_for(what, |store| {
            store
                .json(&format!("data/jobs/{job_id}.json"))
                .filter(|record| test(record))
        })
    }
}

const PUBLISH_OFTEN: [&str; 2] = ["--publish-interval-seconds", "1"];

/// Runs a job that builds one Debian package of `my_tool` and publishes
/// it into `test-apt` under the next rebuild counter. Returns the
/// status of the publish, and where the package goes in a stage.
fn publish_my_tool(c: &Coordinator, session: &str, package: &[u8]) -> (u16, String) {
    let (status, reply) = c.admin(
        "POST",
        "/admin/v1/repositories/test-apt/revisions",
        Some(Value::object([
            ("package", Value::from("my_tool")),
            ("version", Value::from("1.2.3")),
        ])),
    );
    assert_eq!(status, 200, "{reply:?}");
    let revision = reply.get("revision").unwrap().as_i64().unwrap();
    let metadata = Value::object([
        ("version", Value::Int(1)),
        ("format", Value::from("deb")),
        (
            "packages",
            Value::Array(vec![Value::object([
                ("file", Value::from("packages/my-tool.deb")),
                ("kind", Value::from("binary")),
                (
                    "fields",
                    Value::Array(vec![
                        Value::strings(["Package", "ros-rolling-my-tool"]),
                        Value::strings([
                            "Version".to_string(),
                            format!("1.2.3-{revision}resolute"),
                        ]),
                        Value::strings(["Architecture", "amd64"]),
                    ]),
                ),
            ])]),
        ),
    ])
    .to_json();
    let job_id = c.submit("release", "linux", "amd64");
    let job = c.claim(session).unwrap();
    let mut listed = Vec::new();
    for (path, data) in [
        ("packages/my-tool.deb", package),
        ("repo-metadata.json", metadata.as_bytes()),
    ] {
        let target = format!("/worker/v1/jobs/{job_id}/attempts/1/artifacts/{path}");
        assert_eq!(
            c.call(&c.worker_url, "PUT", &target, Some(session), Some(data))
                .0,
            200
        );
        listed.push(Value::object([
            ("path", Value::from(path)),
            ("size", Value::Int(data.len() as i64)),
            ("sha256", Value::from(hex_encode(&sha256(data)))),
        ]));
    }
    assert_eq!(c.finish(session, job, "success", listed).0, 200);
    let (status, _) = c.admin(
        "POST",
        "/admin/v1/repositories/test-apt/publish",
        Some(Value::object([
            ("job_id", Value::Int(job_id)),
            ("package", Value::from("my_tool")),
            ("version", Value::from("1.2.3")),
            ("revision", Value::Int(revision)),
            ("names", Value::strings(["ros-rolling-my-tool"])),
        ])),
    );
    (
        status,
        format!("pool/amd64/my_tool/1.2.3-{revision}resolute/my-tool.deb"),
    )
}

#[test]
fn a_stage_goes_to_the_store_whole_and_its_top_last() {
    let key_path =
        std::env::temp_dir().join(format!("ros2ci-test-store-key-{}", std::process::id()));
    let key =
        ci_openpgp::SigningKey::generate("Test <test@example.invalid>", 1_795_000_000).unwrap();
    fs::write(&key_path, key.to_file_text()).unwrap();
    let store = Store::start();
    let Some(mut c) = Coordinator::start(&[
        "--signing-key",
        key_path.to_str().unwrap(),
        "--publish-url",
        &store.url,
        "--publish-stages",
        "building,testing",
        "--superseded-kept-seconds",
        "0",
        PUBLISH_OFTEN[0],
        PUBLISH_OFTEN[1],
    ]) else {
        return;
    };
    let repository = Value::object([
        ("name", Value::from("test-apt")),
        ("format", Value::from("apt")),
        ("suite", Value::from("resolute")),
        ("version_suffix", Value::from("resolute")),
        ("architectures", Value::strings(["amd64"])),
        ("source_arch", Value::from("amd64")),
    ]);
    assert_eq!(
        c.admin("POST", "/admin/v1/repositories", Some(repository))
            .0,
        201
    );
    // The stages that were asked for are in the store, empty and
    // signed; main was not asked for.
    let top = |stage: &str| format!("repos/test-apt/{stage}/dists/resolute/InRelease");
    for stage in ["building", "testing"] {
        let release = store.stored(&top(stage)).expect(stage);
        assert_eq!(release.cache_control, "no-cache");
        assert_eq!(
            store
                .body(&format!("repos/test-apt/{stage}/key.asc"))
                .unwrap(),
            key.public_key_armored().into_bytes()
        );
    }
    assert!(store
        .keys()
        .iter()
        .all(|k| !k.starts_with("repos/test-apt/main/")));

    // A build: its package is stored before any part of the index, and
    // the signed top after everything it names.
    let session = c.register("release", "linux", "amd64");
    let before = store.changes.lock().unwrap().len();
    let (status, first) = publish_my_tool(&c, &session, b"the first build");
    assert_eq!(status, 200);
    let made: Vec<(String, String)> = store.changes.lock().unwrap()[before..]
        .iter()
        .filter(|(_, key)| key.starts_with("repos/test-apt/building/"))
        .cloned()
        .collect();
    let place = |end: &str| {
        made.iter()
            .position(|(method, key)| method == "PUT" && key.ends_with(end))
            .unwrap_or_else(|| panic!("{end} was not stored: {made:?}"))
    };
    let by_hash = made
        .iter()
        .position(|(_, key)| key.contains("/binary-amd64/by-hash/SHA256/"))
        .expect("the index named by its hash");
    assert!(place(&first) < by_hash, "{made:?}");
    assert!(by_hash < place("/binary-amd64/Packages"), "{made:?}");
    assert!(
        place("/binary-amd64/Packages") < place("/Release"),
        "{made:?}"
    );
    assert_eq!(place("/InRelease"), made.len() - 1, "{made:?}");

    let building = "repos/test-apt/building";
    let package = store.stored(&format!("{building}/{first}")).unwrap();
    assert_eq!(package.body, b"the first build");
    assert_eq!(package.cache_control, "max-age=31536000, immutable");
    assert_eq!(
        package.content_type,
        "application/vnd.debian.binary-package"
    );
    // What the top names by hash is there, and is what it says.
    let packages = store
        .body(&format!(
            "{building}/dists/resolute/main/binary-amd64/Packages"
        ))
        .unwrap();
    assert!(String::from_utf8_lossy(&packages).contains(&format!("Filename: {first}\n")));
    let hash = hex_encode(&sha256(&packages));
    let named = store
        .stored(&format!(
            "{building}/dists/resolute/main/binary-amd64/by-hash/SHA256/{hash}"
        ))
        .unwrap();
    assert_eq!(named.body, packages);
    assert_eq!(named.cache_control, "max-age=31536000, immutable");
    let release = String::from_utf8(store.body(&top("building")).unwrap()).unwrap();
    assert!(release.contains(&format!(
        " {hash} {} main/binary-amd64/Packages\n",
        packages.len()
    )));
    // Nothing of it is in testing, which does not list the build.
    assert!(store
        .body(&format!("repos/test-apt/testing/{first}"))
        .is_none());

    // While the store fails, a publish says so: builds read the
    // building stage there. The store is as it was.
    store.failing.store(true, Ordering::SeqCst);
    let (status, second) = publish_my_tool(&c, &session, b"the second build");
    assert_eq!(status, 502);
    assert_eq!(
        String::from_utf8(store.body(&top("building")).unwrap()).unwrap(),
        release
    );
    // When it works again the stage is brought up to date with nobody
    // asking, and the build it no longer lists is removed, after the
    // top that stopped naming it was replaced.
    let before = store.changes.lock().unwrap().len();
    store.failing.store(false, Ordering::SeqCst);
    store.wait_for("the second build", |store| {
        store
            .body(&format!("{building}/{first}"))
            .is_none()
            .then_some(())
    });
    assert_eq!(
        store.body(&format!("{building}/{second}")).unwrap(),
        b"the second build"
    );
    let made = store.changes.lock().unwrap()[before..].to_vec();
    let at = |method: &str, end: &str| {
        made.iter()
            .position(|(m, key)| m == method && key.ends_with(end))
            .unwrap_or_else(|| panic!("no {method} of {end}: {made:?}"))
    };
    assert!(at("PUT", &second) < at("PUT", "building/dists/resolute/InRelease"));
    assert!(at("PUT", "building/dists/resolute/InRelease") < at("DELETE", &first));
    let packages = store
        .body(&format!(
            "{building}/dists/resolute/main/binary-amd64/Packages"
        ))
        .unwrap();
    assert!(String::from_utf8_lossy(&packages).contains(&format!("Filename: {second}\n")));

    // A stage that did not change is not sent again by a restart.
    let puts = store.stored(&top("building")).unwrap().puts;
    c.restart();
    thread::sleep(Duration::from_millis(2500));
    assert_eq!(store.stored(&top("building")).unwrap().puts, puts);

    // Another store holds nothing, so every stage is put there whole.
    let other = Store::start();
    let index = c.options.iter().position(|o| *o == store.url).unwrap();
    c.options[index] = other.url.clone();
    c.restart();
    other.wait_for("the stage in the new store", |other| {
        other
            .body(&top("building"))
            .filter(|_| other.body(&top("testing")).is_some())
    });
    assert_eq!(
        other.body(&format!("{building}/{second}")).unwrap(),
        b"the second build"
    );
    assert!(other.body(&format!("{building}/{first}")).is_none());
    let _ = fs::remove_file(&key_path);
}

#[test]
fn a_job_is_published_with_its_log_as_it_runs() {
    let store = Store::start();
    let Some(c) = Coordinator::start(&[
        "--publish-url",
        &store.url,
        PUBLISH_OFTEN[0],
        PUBLISH_OFTEN[1],
    ]) else {
        return;
    };
    let session = c.register("release", "linux", "amd64");
    let job_id = c.submit("release", "linux", "amd64");
    let waiting = c.submit("release", "linux", "amd64");
    let job = c.claim(&session).unwrap();
    assert_eq!(job, (job_id, 1));

    // A log of more than one piece, with the last piece not full.
    let piece = 128 * 1024;
    let log: Vec<u8> = (0..200_000)
        .map(|i| b"0123456789abcdef\n"[i % 17])
        .collect();
    let log_bytes = |record: &Value| record.get("log").unwrap().get("bytes").unwrap().as_i64();
    c.report(&session, job, 0, &log[..150_000]);
    let record = store.job(job_id, "the job while it runs", |r| {
        log_bytes(r) == Some(150_000)
    });
    assert_eq!(str_of(&record, "state"), "running");
    assert_eq!(str_of(&record, "worker"), "test worker");
    assert_eq!(str_of(&record, "pool"), "release");
    assert!(!str_of(&record, "written_at").is_empty());
    assert_eq!(
        record.get("summary").unwrap().to_json(),
        r#"{"kind":"run","command":["run"],"parameters":{},"private":false}"#
    );
    assert_eq!(
        record.get("log").unwrap().to_json(),
        r#"{"attempt":1,"bytes":150000,"segment_bytes":131072,"withheld":false}"#
    );
    let first = store.stored(&format!("logs/{job_id}/1/0.txt")).unwrap();
    assert_eq!(first.body, &log[..piece]);
    assert_eq!(first.content_type, "text/plain; charset=utf-8");
    assert!(
        first.cache_control.contains("immutable"),
        "a full piece never changes"
    );
    let last = store.stored(&format!("logs/{job_id}/1/1.txt")).unwrap();
    assert_eq!(last.body, &log[piece..150_000]);
    assert_eq!(last.cache_control, "max-age=5");

    // More log: the piece that was not full is written again, the full
    // one is not.
    c.report(&session, job, 150_000, &log[150_000..]);
    store.job(job_id, "the job with all its log", |r| {
        log_bytes(r) == Some(200_000)
    });
    assert_eq!(
        store.body(&format!("logs/{job_id}/1/1.txt")).unwrap(),
        &log[piece..]
    );
    assert_eq!(
        store
            .stored(&format!("logs/{job_id}/1/0.txt"))
            .unwrap()
            .puts,
        1
    );

    // A job that has only been queued has no page; the list names it.
    assert!(store.body(&format!("data/jobs/{waiting}.json")).is_none());
    let jobs = store.wait_for("the list of jobs", |store| {
        store.json("data/jobs.json").filter(|jobs| {
            jobs.get("running_count").unwrap().as_i64() == Some(1)
                && jobs.get("queued_count").unwrap().as_i64() == Some(1)
        })
    });
    let listed = |state: &str| -> Vec<i64> {
        jobs.get(state)
            .unwrap()
            .as_array()
            .unwrap()
            .iter()
            .map(|job| job.get("job_id").unwrap().as_i64().unwrap())
            .collect()
    };
    assert_eq!(listed("running"), [job_id]);
    assert_eq!(listed("queued"), [waiting]);
    assert_eq!(listed("finished"), [0i64; 0]);
    let workers = store.wait_for("the worker with its job", |store| {
        store.json("data/workers.json").filter(|workers| {
            workers.get("workers").unwrap().as_array().unwrap()[0]
                .get("job_id")
                .unwrap()
                .as_i64()
                == Some(job_id)
        })
    });
    let worker = &workers.get("workers").unwrap().as_array().unwrap()[0];
    assert_eq!(str_of(worker, "state"), "running");
    assert_eq!(str_of(worker, "name"), "test worker");
    let overview = store.wait_for("the overview", |store| {
        store.json("data/overview.json").filter(|overview| {
            overview
                .get("jobs")
                .unwrap()
                .get("running")
                .unwrap()
                .as_i64()
                == Some(1)
        })
    });
    assert_eq!(
        overview.get("workers").unwrap().to_json(),
        r#"{"online":1,"silent":0,"draining":0}"#
    );

    // The end of the job.
    let (status, reply) = c.finish(&session, job, "success", vec![]);
    assert_eq!(status, 200, "{reply:?}");
    let record = store.job(job_id, "the finished job", |r| {
        str_of(r, "state") == "finished"
    });
    assert_eq!(str_of(&record, "outcome"), "success");
    assert_eq!(record.get("exit_code").unwrap().as_i64(), Some(0));
    assert_eq!(log_bytes(&record), Some(200_000));
    let stored = store.stored(&format!("data/jobs/{job_id}.json")).unwrap();
    assert_eq!(stored.content_type, "application/json");
    assert_eq!(stored.cache_control, "max-age=300");

    // The heartbeat is written whether or not anything changes.
    let beat = |store: &Store| store.json("data/heartbeat.json");
    let before = beat(&store).unwrap();
    assert_eq!(before.get("interval_seconds").unwrap().as_i64(), Some(1));
    store.wait_for("another heartbeat", |store| {
        beat(store).filter(|now| str_of(now, "written_at") != str_of(&before, "written_at"))
    });
    // Documents that did not change were not written again meanwhile.
    let puts = store.stored("data/overview.json").unwrap().puts;
    thread::sleep(Duration::from_millis(2500));
    assert_eq!(store.stored("data/overview.json").unwrap().puts, puts);
}

#[test]
fn publishing_catches_up_after_the_store_fails_and_after_a_restart() {
    let store = Store::start();
    let Some(mut c) = Coordinator::start(&[
        "--publish-url",
        &store.url,
        PUBLISH_OFTEN[0],
        PUBLISH_OFTEN[1],
    ]) else {
        return;
    };
    let session = c.register("release", "linux", "amd64");
    store.failing.store(true, Ordering::SeqCst);
    let job_id = c.submit("release", "linux", "amd64");
    let job = c.claim(&session).unwrap();
    c.report(&session, job, 0, b"hello\n");
    assert_eq!(c.finish(&session, job, "success", vec![]).0, 200);
    thread::sleep(Duration::from_millis(2500));
    assert!(store.body(&format!("data/jobs/{job_id}.json")).is_none());

    // What is to be published is in the database, so a restart loses
    // none of it.
    c.restart();
    thread::sleep(Duration::from_millis(1500));
    store.failing.store(false, Ordering::SeqCst);
    let record = store.job(job_id, "the job after the store came back", |r| {
        str_of(r, "state") == "finished"
    });
    assert_eq!(
        record.get("log").unwrap().get("bytes").unwrap().as_i64(),
        Some(6)
    );
    assert_eq!(
        store.body(&format!("logs/{job_id}/1/0.txt")).unwrap(),
        b"hello\n"
    );

    // Somewhere new holds nothing, so everything is published there.
    let second = Store::start();
    let index = c.options.iter().position(|o| *o == store.url).unwrap();
    c.options[index] = second.url.clone();
    c.restart();
    second.job(job_id, "the job in the new place", |r| {
        str_of(r, "state") == "finished"
    });
    assert_eq!(
        second.body(&format!("logs/{job_id}/1/0.txt")).unwrap(),
        b"hello\n"
    );
}

#[test]
fn the_log_of_a_job_that_reads_a_private_file_is_not_published() {
    let store = Store::start();
    let Some(c) = Coordinator::start(&[
        "--publish-url",
        &store.url,
        PUBLISH_OFTEN[0],
        PUBLISH_OFTEN[1],
    ]) else {
        return;
    };
    let put = |name: &str| {
        c.call(
            &c.admin_url,
            "PUT",
            &format!("/admin/v1/files/{name}"),
            None,
            Some(b"contents"),
        )
        .0
    };
    assert_eq!(put("licence.dat?private=true"), 200);
    assert_eq!(put("tool.tar"), 200);
    let (_, listing) = c.admin("GET", "/admin/v1/files", None);
    let private: Vec<(&str, bool)> = listing
        .get("files")
        .unwrap()
        .as_array()
        .unwrap()
        .iter()
        .map(|f| {
            (
                str_of(f, "name"),
                f.get("private").unwrap().as_bool().unwrap(),
            )
        })
        .collect();
    assert_eq!(private, [("licence.dat", true), ("tool.tar", false)]);

    let session = c.register("release", "linux", "amd64");
    let run = |file: &str| -> Value {
        let mut request = job_request("release", "linux", "amd64");
        let Value::Object(members) = &mut request else {
            unreachable!()
        };
        let Value::Object(description) = &mut members.iter_mut().last().unwrap().1 else {
            unreachable!()
        };
        description.push((
            "inputs".to_string(),
            Value::Array(vec![Value::object([
                ("name", Value::from("input")),
                ("url", Value::from(format!("stored:{file}"))),
            ])]),
        ));
        let (status, reply) = c.admin("POST", "/admin/v1/jobs", Some(request));
        assert_eq!(status, 201, "{reply:?}");
        let job_id = reply.get("job_id").unwrap().as_i64().unwrap();
        let job = c.claim(&session).unwrap();
        assert_eq!(job.0, job_id);
        c.report(&session, job, 0, b"the licence key is 1234\n");
        assert_eq!(c.finish(&session, job, "success", vec![]).0, 200);
        store.job(job_id, "a finished job", |r| {
            str_of(r, "state") == "finished"
        })
    };
    let secret = run("licence.dat");
    assert_eq!(
        secret.get("log").unwrap().to_json(),
        r#"{"attempt":1,"bytes":0,"segment_bytes":131072,"withheld":true}"#
    );
    let open = run("tool.tar");
    assert_eq!(
        open.get("log").unwrap().get("withheld").unwrap().as_bool(),
        Some(false)
    );
    let secret_id = secret.get("job_id").unwrap().as_i64().unwrap();
    let open_id = open.get("job_id").unwrap().as_i64().unwrap();
    assert!(store.body(&format!("logs/{open_id}/1/0.txt")).is_some());
    assert!(
        !store
            .keys()
            .iter()
            .any(|key| key.starts_with(&format!("logs/{secret_id}/"))),
        "{:?}",
        store.keys()
    );
    // Nothing that was published holds what the job printed.
    for key in store.keys() {
        if key.starts_with(&format!("logs/{open_id}/")) {
            continue;
        }
        let body = store.body(&key).unwrap();
        assert!(
            !String::from_utf8_lossy(&body).contains("1234"),
            "{key} holds the log"
        );
    }
}

#[test]
fn the_files_of_the_site_are_stored_at_start() {
    let directory = std::env::temp_dir().join(format!("ros2ci-test-site-{}", std::process::id()));
    let _ = fs::remove_dir_all(&directory);
    fs::create_dir_all(directory.join("pictures")).unwrap();
    fs::write(directory.join("index.html"), "<!doctype html>").unwrap();
    fs::write(directory.join("site.js"), "'use strict';").unwrap();
    fs::write(directory.join("pictures/mark.svg"), "<svg/>").unwrap();
    fs::write(directory.join(".hidden"), "not for publishing").unwrap();
    let store = Store::start();
    let Some(c) = Coordinator::start(&[
        "--publish-url",
        &store.url,
        "--site-dir",
        directory.to_str().unwrap(),
    ]) else {
        return;
    };
    let types: Vec<(String, String)> = store
        .keys()
        .into_iter()
        .filter(|key| !key.starts_with("data/"))
        .map(|key| {
            let stored = store.stored(&key).unwrap();
            (key, stored.content_type)
        })
        .collect();
    let expected = [
        ("index.html", "text/html; charset=utf-8"),
        ("pictures/mark.svg", "image/svg+xml"),
        ("site.js", "text/javascript; charset=utf-8"),
    ];
    assert_eq!(
        types
            .iter()
            .map(|(key, kind)| (key.as_str(), kind.as_str()))
            .collect::<Vec<_>>(),
        expected
    );
    assert_eq!(store.body("index.html").unwrap(), b"<!doctype html>");
    drop(c);
    let _ = fs::remove_dir_all(&directory);
}

/// Stands in for a metrics backend: keeps the bodies posted to
/// `/v1/metrics` with the right content type and Authorization.
fn serve_metrics() -> (String, Arc<Mutex<Vec<Value>>>) {
    use ci_http::server::Response;
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
    let received: Arc<Mutex<Vec<Value>>> = Arc::default();
    let kept = Arc::clone(&received);
    thread::spawn(move || {
        ci_http::server::serve(listener, 2, Ok, move |request| {
            let right = request.method == "POST"
                && request.path == "/v1/metrics"
                && request.header("content-type") == Some("application/json")
                && request.header("authorization") == Some("Bearer test-metrics");
            let Ok(Some(body)) = request.body_bytes(16 << 20) else {
                return Response::text(400, "no body");
            };
            if !right {
                return Response::text(400, "not an OTLP export");
            }
            match ci_json::parse_bytes(&body) {
                Ok(value) => kept.lock().unwrap().push(value),
                Err(_) => return Response::text(400, "not JSON"),
            }
            Response::text(200, "{}")
        })
    });
    (url, received)
}

/// The data points of a metric in an OTLP request, if it has any.
fn metric_points(request: &Value, name: &str) -> Vec<Value> {
    let list = |value: &Value, member: &str| -> Vec<Value> {
        value
            .get(member)
            .and_then(Value::as_array)
            .unwrap_or(&[])
            .to_vec()
    };
    let mut points = Vec::new();
    for resource in list(request, "resourceMetrics") {
        for scope in list(&resource, "scopeMetrics") {
            for metric in list(&scope, "metrics") {
                if metric.get("name").and_then(Value::as_str) == Some(name) {
                    points.extend(list(metric.get("gauge").unwrap(), "dataPoints"));
                }
            }
        }
    }
    points
}

#[test]
fn health_is_kept_published_and_exported() {
    let store = Store::start();
    let (metrics_url, metrics) = serve_metrics();
    let Some(mut c) = Coordinator::start(&[
        "--publish-url",
        &store.url,
        PUBLISH_OFTEN[0],
        PUBLISH_OFTEN[1],
        "--health-interval-seconds",
        "1",
        "--otlp-url",
        &metrics_url,
        // A worker is silent after three seconds.
        "--lease-seconds",
        "4",
        "--report-interval-seconds",
        "1",
        "--claim-interval-seconds",
        "1",
    ]) else {
        return;
    };
    let (status, reply) = c.admin(
        "POST",
        "/admin/v1/worker-tokens",
        Some(Value::object([
            ("name", Value::from("builder")),
            ("pool", Value::from("release")),
        ])),
    );
    assert_eq!(status, 201, "{reply:?}");
    let enrolment = reply.get("token").unwrap().as_str().unwrap().to_string();
    let register = |identity: &str| -> (u16, Value) {
        c.worker(
            "/worker/v1/register",
            &enrolment,
            Value::object([
                ("protocol_version", Value::Int(1)),
                ("os", Value::from("linux")),
                ("arch", Value::from("amd64")),
                ("identity", Value::from(identity)),
            ]),
        )
    };
    let (status, reply) = register("not a plain name");
    assert_eq!(status, 400, "{reply:?}");
    let (status, reply) = register("worker-one");
    assert_eq!(status, 200, "{reply:?}");
    let first_id = reply.get("worker_id").unwrap().as_i64().unwrap();
    let session = str_of(&reply, "session_token").to_string();

    let health = |free: i64| {
        Value::object([(
            "health",
            Value::object([
                ("cpus", Value::Int(8)),
                ("load1", Value::Float(1.25)),
                ("memory_total_bytes", Value::Int(16_000_000_000)),
                ("memory_available_bytes", Value::Int(8_000_000_000)),
                ("surprise", Value::from("<b>not kept</b>")),
                (
                    "disks",
                    Value::Array(vec![Value::object([
                        ("path", Value::from("/work")),
                        ("total_bytes", Value::Int(100_000_000_000)),
                        ("free_bytes", Value::Int(free)),
                    ])]),
                ),
            ]),
        )])
    };
    let workers = |store: &Store| -> Option<Vec<Value>> {
        Some(
            store
                .json("data/workers.json")?
                .get("workers")?
                .as_array()?
                .to_vec(),
        )
    };
    let problems = |store: &Store| -> Option<Vec<String>> {
        Some(
            store
                .json("data/health.json")?
                .get("problems")?
                .as_array()?
                .iter()
                .map(|p| str_of(p, "text").to_string())
                .collect(),
        )
    };
    let problem_count = |store: &Store| -> Option<i64> {
        store.json("data/overview.json")?.get("problems")?.as_i64()
    };

    // A worker whose disk is nearly full says so with a Claim.
    let (status, _) = c.worker("/worker/v1/claim", &session, health(2_000_000_000));
    assert_eq!(status, 200);
    let listed = store.wait_for("the worker with a full disk", |store| {
        workers(store).filter(|w| {
            w.len() == 1 && !w[0].get("problems").unwrap().as_array().unwrap().is_empty()
        })
    });
    assert_eq!(
        listed[0].get("health").unwrap().to_json(),
        r#"{"cpus":8,"load1":1.25,"cpu_percent":null,"memory_total_bytes":16000000000,"memory_available_bytes":8000000000,"disks":[{"path":"/work","total_bytes":100000000000,"free_bytes":2000000000}]}"#
    );
    assert_eq!(
        listed[0].get("problems").unwrap().to_json(),
        r#"["the disk that holds /work is 98% full, with 2.0 GB left"]"#
    );
    let expected = format!(
        "Worker {first_id} (builder, pool release): the disk that holds /work is 98% full, \
         with 2.0 GB left"
    );
    store.wait_for("the full disk as a problem", |store| {
        (problems(store)? == [expected.clone()] && problem_count(store)? == 1).then_some(())
    });

    // The disk is cleared: the problem goes. This time the worker says
    // so with a Report.
    let job_id = c.submit("release", "linux", "amd64");
    let job = c.claim(&session).unwrap();
    assert_eq!(job.0, job_id);
    let mut report = health(60_000_000_000);
    if let Value::Object(members) = &mut report {
        members.push(("job_id".to_string(), Value::Int(job.0)));
        members.push(("attempt".to_string(), Value::Int(job.1)));
        members.push(("log_offset".to_string(), Value::Int(0)));
    }
    let (status, reply) = c.worker("/worker/v1/report", &session, report);
    assert_eq!(status, 200, "{reply:?}");
    store.wait_for("no problem once the disk is cleared", |store| {
        (problems(store)?.is_empty() && problem_count(store)? == 0).then_some(())
    });
    c.finish(&session, job, "success", vec![]);

    // The system's own sample: PostgreSQL, the queue and the workers.
    let document = store.wait_for("a sample of the system", |store| {
        store
            .json("data/health.json")
            .filter(|d| !d.get("current").unwrap().is_null())
    });
    let current = document.get("current").unwrap();
    let database = current.get("database").unwrap();
    assert!(database.get("size_bytes").unwrap().as_i64().unwrap() > 1_000_000);
    assert!(database.get("connections").unwrap().as_i64().unwrap() >= 1);
    assert!(database.get("max_connections").unwrap().as_i64().unwrap() >= 1);
    let machine = current.get("coordinator").unwrap().get("machine").unwrap();
    assert_eq!(machine.get("disks").unwrap().as_array().unwrap().len(), 1);
    let history = document.get("history").unwrap();
    let columns = history.get("columns").unwrap().as_array().unwrap().len();
    assert_eq!(columns, 13);
    for row in history.get("rows").unwrap().as_array().unwrap() {
        assert_eq!(row.as_array().unwrap().len(), columns);
    }

    // The same numbers reach the metrics backend.
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let received = metrics.lock().unwrap().clone();
        let found = received.iter().rev().find_map(|request| {
            let free = metric_points(request, "ros2ci.machine.disk.free");
            let ours = free.iter().find(|point| {
                point
                    .to_json()
                    .contains(r#"{"key":"machine","value":{"stringValue":"worker"}}"#)
            })?;
            Some((request.clone(), ours.clone()))
        });
        if let Some((request, ours)) = found {
            assert_eq!(str_of(&ours, "asInt"), "60000000000");
            let attributes = ours.get("attributes").unwrap().to_json();
            for expected in [
                format!(r#"{{"key":"worker","value":{{"stringValue":"{first_id}"}}}}"#),
                r#"{"key":"pool","value":{"stringValue":"release"}}"#.to_string(),
                r#"{"key":"name","value":{"stringValue":"builder"}}"#.to_string(),
                r#"{"key":"path","value":{"stringValue":"/work"}}"#.to_string(),
            ] {
                assert!(attributes.contains(&expected), "{attributes}");
            }
            assert_eq!(metric_points(&request, "ros2ci.jobs.queued").len(), 1);
            assert_eq!(metric_points(&request, "ros2ci.database.size").len(), 1);
            assert_eq!(metric_points(&request, "ros2ci.workers").len(), 2);
            assert!(
                request.to_json().contains(
                    r#"{"key":"service.name","value":{"stringValue":"ros2ci-coordinator"}}"#
                ),
                "the export names the service"
            );
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the metrics backend never received the worker's disk; it has {} exports",
            received.len()
        );
        thread::sleep(Duration::from_millis(100));
    }

    // The worker stops calling: after three seconds it is silent, and
    // that is a problem.
    let expected = format!("Worker {first_id} (builder, pool release): has not called for");
    store.wait_for("the silent worker as a problem", |store| {
        let listed = workers(store)?;
        let found = problems(store)?;
        (listed.len() == 1
            && str_of(&listed[0], "state") == "silent"
            && found.len() == 1
            && found[0].starts_with(&expected))
        .then_some(())
    });

    // The same worker starts again and registers: it takes the place of
    // its earlier entry, and nothing is wrong any more.
    let (status, reply) = register("worker-one");
    assert_eq!(status, 200, "{reply:?}");
    let second_id = reply.get("worker_id").unwrap().as_i64().unwrap();
    assert_ne!(second_id, first_id);
    store.wait_for("the worker that started again, alone", |store| {
        let listed = workers(store)?;
        (listed.len() == 1
            && listed[0].get("worker_id").unwrap().as_i64() == Some(second_id)
            && str_of(&listed[0], "state") == "idle"
            && problems(store)?.is_empty())
        .then_some(())
    });
    // Another worker under the same token is not that worker.
    let (status, reply) = register("worker-two");
    assert_eq!(status, 200, "{reply:?}");
    store.wait_for("two workers", |store| {
        workers(store).filter(|w| w.len() == 2).map(|_| ())
    });

    // The history outlives a restart.
    let rows = |store: &Store| -> Option<Vec<i64>> {
        Some(
            store
                .json("data/health.json")?
                .get("history")?
                .get("rows")?
                .as_array()?
                .iter()
                .filter_map(|row| row.as_array()?.first()?.as_i64())
                .collect(),
        )
    };
    let before = store.wait_for("some history", |store| rows(store).filter(|r| r.len() >= 3));
    c.restart();
    store.wait_for("the history after a restart", |store| {
        let after = rows(store)?;
        (after.len() > before.len() && after.starts_with(&before)).then_some(())
    });
}

#[test]
fn a_worker_that_starts_again_gives_up_the_job_it_had() {
    let Some(c) = Coordinator::start(&[]) else {
        return;
    };
    let (status, reply) = c.admin(
        "POST",
        "/admin/v1/worker-tokens",
        Some(Value::object([
            ("name", Value::from("builder")),
            ("pool", Value::from("release")),
        ])),
    );
    assert_eq!(status, 201, "{reply:?}");
    let enrolment = reply.get("token").unwrap().as_str().unwrap().to_string();
    let register = |identity: &str| -> String {
        let (status, reply) = c.worker(
            "/worker/v1/register",
            &enrolment,
            Value::object([
                ("protocol_version", Value::Int(1)),
                ("os", Value::from("linux")),
                ("arch", Value::from("amd64")),
                ("identity", Value::from(identity)),
            ]),
        );
        assert_eq!(status, 200, "{reply:?}");
        str_of(&reply, "session_token").to_string()
    };
    let one = register("machine-one");
    let two = register("machine-two");
    let first = c.submit("release", "linux", "amd64");
    let second = c.submit("release", "linux", "amd64");
    assert_eq!(c.claim(&one).unwrap(), (first, 1));
    assert_eq!(c.claim(&two).unwrap(), (second, 1));

    // The first machine's worker starts again. The lease is a minute,
    // but its job goes back to the queue at once; the other worker's
    // job is not touched.
    let again = register("machine-one");
    let status = c.wait_for_state(first, "queued");
    assert_eq!(status.get("attempt").unwrap().as_i64(), Some(1));
    assert_eq!(str_of(&c.status(second), "state"), "running");
    // What the earlier registration still says about the job is refused.
    let (action, _) = c.report(&one, (first, 1), 0, b"too late");
    assert_eq!(action, "abandon");
    let (action, _) = c.report(&two, (second, 1), 0, b"still here");
    assert_eq!(action, "continue");
    drop(again);
}

/// What a webhook was sent: the headers that matter and the body.
#[derive(Clone)]
struct Alerted {
    event: String,
    signature: String,
    authorization: String,
    body: Vec<u8>,
}

impl Alerted {
    fn json(&self) -> Value {
        ci_json::parse_bytes(&self.body).unwrap()
    }
}

/// Stands in for whatever takes alerts. While `down` is set it answers
/// 503 and counts what it refused.
struct Webhook {
    url: String,
    received: Arc<Mutex<Vec<Alerted>>>,
    down: Arc<AtomicBool>,
    refused: Arc<AtomicU32>,
}

impl Webhook {
    fn start() -> Webhook {
        use ci_http::server::Response;
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let webhook = Webhook {
            url: format!(
                "http://127.0.0.1:{}/hook/secret-part",
                listener.local_addr().unwrap().port()
            ),
            received: Arc::default(),
            down: Arc::default(),
            refused: Arc::default(),
        };
        let (received, down, refused) = (
            Arc::clone(&webhook.received),
            Arc::clone(&webhook.down),
            Arc::clone(&webhook.refused),
        );
        thread::spawn(move || {
            ci_http::server::serve(listener, 2, Ok, move |request| {
                let Ok(Some(body)) = request.body_bytes(1 << 20) else {
                    return Response::text(400, "no body");
                };
                if request.method != "POST"
                    || request.path != "/hook/secret-part"
                    || request.header("content-type") != Some("application/json")
                {
                    return Response::text(400, "not an alert");
                }
                if down.load(Ordering::SeqCst) {
                    refused.fetch_add(1, Ordering::SeqCst);
                    return Response::text(503, "down for now");
                }
                let header = |name: &str| request.header(name).unwrap_or("").to_string();
                received.lock().unwrap().push(Alerted {
                    event: header("x-ros2ci-event"),
                    signature: header("x-ros2ci-signature"),
                    authorization: header("authorization"),
                    body,
                });
                Response::text(200, "taken")
            })
        });
        webhook
    }

    fn events(&self) -> Vec<String> {
        self.received
            .lock()
            .unwrap()
            .iter()
            .map(|alerted| alerted.event.clone())
            .collect()
    }

    /// Waits until `count` messages have been taken and returns them.
    fn wait_for(&self, count: usize, what: &str) -> Vec<Alerted> {
        let deadline = Instant::now() + Duration::from_secs(40);
        loop {
            let received = self.received.lock().unwrap().clone();
            if received.len() >= count {
                return received;
            }
            assert!(
                Instant::now() < deadline,
                "the webhook never got {what}; it has {:?}",
                self.events()
            );
            thread::sleep(Duration::from_millis(100));
        }
    }
}

/// A worker's Claim that says how its machine is doing.
fn machine_health(free: i64) -> Value {
    Value::object([(
        "health",
        Value::object([
            ("cpus", Value::Int(8)),
            ("load1", Value::Float(1.25)),
            ("memory_total_bytes", Value::Int(16_000_000_000)),
            ("memory_available_bytes", Value::Int(8_000_000_000)),
            (
                "disks",
                Value::Array(vec![Value::object([
                    ("path", Value::from("/work")),
                    ("total_bytes", Value::Int(100_000_000_000)),
                    ("free_bytes", Value::Int(free)),
                ])]),
            ),
        ]),
    )])
}

/// Registers a worker that names itself, and returns its number and
/// its session.
fn register_named(c: &Coordinator, identity: &str) -> (i64, String) {
    let (status, reply) = c.admin(
        "POST",
        "/admin/v1/worker-tokens",
        Some(Value::object([
            ("name", Value::from("builder")),
            ("pool", Value::from("release")),
        ])),
    );
    assert_eq!(status, 201, "{reply:?}");
    let enrolment = reply.get("token").unwrap().as_str().unwrap().to_string();
    let (status, reply) = c.worker(
        "/worker/v1/register",
        &enrolment,
        Value::object([
            ("protocol_version", Value::Int(1)),
            ("os", Value::from("linux")),
            ("arch", Value::from("amd64")),
            ("identity", Value::from(identity)),
        ]),
    );
    assert_eq!(status, 200, "{reply:?}");
    (
        reply.get("worker_id").unwrap().as_i64().unwrap(),
        str_of(&reply, "session_token").to_string(),
    )
}

const FULL: i64 = 2_000_000_000;
const ROOMY: i64 = 60_000_000_000;

#[test]
fn a_webhook_is_told_of_a_problem_once_and_of_its_end_once() {
    let webhook = Webhook::start();
    let Some(c) = Coordinator::start(&[
        "--alert-url",
        &webhook.url,
        "--alert-after-seconds",
        "2",
        "--alert-clear-after-seconds",
        "2",
        "--alert-remind-seconds",
        "5",
        "--site-url",
        "https://site.example/",
        "--health-interval-seconds",
        "1",
    ]) else {
        return;
    };
    let (worker_id, session) = register_named(&c, "worker-one");
    let say = |free: i64| {
        let (status, _) = c.worker("/worker/v1/claim", &session, machine_health(free));
        assert_eq!(status, 200);
    };

    // The disk fills: after two seconds the webhook is told.
    say(FULL);
    let said = Instant::now();
    let received = webhook.wait_for(1, "the full disk");
    assert!(said.elapsed() >= Duration::from_secs(1), "told too soon");
    let first = &received[0];
    assert_eq!(first.event, "appeared");
    assert_eq!(first.authorization, "Bearer test-alerts");
    assert_eq!(
        first.signature,
        format!(
            "sha256={}",
            hex_encode(&ci_crypto::hmac_sha256(b"test-alert-secret", &first.body))
        )
    );
    let document = first.json();
    assert_eq!(document.get("version").unwrap().as_i64(), Some(1));
    assert!(document.get("id").unwrap().as_i64().unwrap() > 0);
    assert_eq!(str_of(&document, "event"), "appeared");
    assert_eq!(str_of(&document, "site"), "https://site.example/");
    let problem = document.get("problem").unwrap();
    let id = str_of(problem, "id").to_string();
    assert!(
        id.starts_with("worker/") && id.ends_with("/disk:/work"),
        "{id}"
    );
    assert_eq!(str_of(problem, "about"), "worker");
    assert_eq!(problem.get("worker_id").unwrap().as_i64(), Some(worker_id));
    assert_eq!(
        str_of(problem, "text"),
        format!(
            "Worker {worker_id} (builder, pool release): the disk that holds /work is 98% full, \
             with 2.0 GB left"
        )
    );
    assert!(str_of(problem, "since").ends_with('Z'));
    let open = document.get("open").unwrap().as_array().unwrap();
    assert_eq!(open.len(), 1);
    assert_eq!(str_of(&open[0], "id"), id);

    // It still stands five seconds on: the webhook is told again.
    let received = webhook.wait_for(2, "a reminder");
    assert_eq!(received[1].event, "reminder");
    assert_eq!(str_of(received[1].json().get("problem").unwrap(), "id"), id);

    // The disk is cleared: after two seconds the webhook is told, once.
    say(ROOMY);
    let received = webhook.wait_for(3, "the end of the problem");
    assert_eq!(received[2].event, "cleared");
    let document = received[2].json();
    assert_eq!(str_of(document.get("problem").unwrap(), "id"), id);
    assert!(document.get("open").unwrap().as_array().unwrap().is_empty());

    // A disk that fills and is cleared within the delay says nothing.
    say(FULL);
    thread::sleep(Duration::from_millis(500));
    say(ROOMY);
    thread::sleep(Duration::from_secs(6));
    assert_eq!(webhook.events(), ["appeared", "reminder", "cleared"]);

    // An administrator can try the webhook out, and see what waits.
    let (status, reply) = c.admin("POST", "/admin/v1/alerts/test", None);
    assert_eq!(status, 200, "{reply:?}");
    let tried = reply.get("webhooks").unwrap().as_array().unwrap();
    assert_eq!(tried.len(), 1);
    assert_eq!(tried[0].get("delivered"), Some(&Value::Bool(true)));
    // The address of a webhook may hold a secret: only its host is said.
    assert!(!reply.to_json().contains("secret-part"), "{reply:?}");
    assert_eq!(webhook.events().last().map(String::as_str), Some("test"));
    let (status, reply) = c.admin("GET", "/admin/v1/alerts", None);
    assert_eq!(status, 200, "{reply:?}");
    assert!(!reply.to_json().contains("secret-part"), "{reply:?}");
    let listed = reply.get("webhooks").unwrap().as_array().unwrap();
    assert_eq!(listed[0].get("messages_waiting").unwrap().as_i64(), Some(0));
    assert!(reply
        .get("problems")
        .unwrap()
        .as_array()
        .unwrap()
        .is_empty());
}

#[test]
fn a_webhook_that_was_down_gets_each_message_once_and_a_restart_repeats_nothing() {
    let webhook = Webhook::start();
    webhook.down.store(true, Ordering::SeqCst);
    let Some(mut c) = Coordinator::start(&[
        "--alert-url",
        &webhook.url,
        "--alert-after-seconds",
        "1",
        "--alert-clear-after-seconds",
        "1",
        "--alert-remind-seconds",
        "0",
        "--health-interval-seconds",
        "1",
    ]) else {
        return;
    };
    let (_, session) = register_named(&c, "worker-one");
    let say = |c: &Coordinator, free: i64| {
        let (status, _) = c.worker("/worker/v1/claim", &session, machine_health(free));
        assert_eq!(status, 200);
    };

    // The disk fills while the webhook is down: the message waits.
    say(&c, FULL);
    let deadline = Instant::now() + Duration::from_secs(20);
    while webhook.refused.load(Ordering::SeqCst) == 0 {
        assert!(Instant::now() < deadline, "the webhook was never tried");
        thread::sleep(Duration::from_millis(100));
    }
    let (status, reply) = c.admin("GET", "/admin/v1/alerts", None);
    assert_eq!(status, 200, "{reply:?}");
    let listed = reply.get("webhooks").unwrap().as_array().unwrap();
    assert_eq!(listed[0].get("messages_waiting").unwrap().as_i64(), Some(1));
    assert_eq!(str_of(&listed[0], "last_error"), "it answered 503");

    // The coordinator is stopped and started; then the webhook is back.
    // The message that waited arrives, once.
    c.restart();
    say(&c, FULL);
    webhook.down.store(false, Ordering::SeqCst);
    let received = webhook.wait_for(1, "the message that waited");
    assert_eq!(received[0].event, "appeared");
    let first_number = received[0].json().get("id").unwrap().as_i64().unwrap();

    // Another restart, with the problem still standing, says nothing new.
    c.restart();
    say(&c, FULL);
    thread::sleep(Duration::from_secs(4));
    assert_eq!(webhook.events(), ["appeared"]);

    say(&c, ROOMY);
    let received = webhook.wait_for(2, "the end of the problem");
    assert_eq!(received[1].event, "cleared");
    assert!(received[1].json().get("id").unwrap().as_i64().unwrap() > first_number);
    thread::sleep(Duration::from_secs(3));
    assert_eq!(webhook.events(), ["appeared", "cleared"]);
}

#[test]
fn the_history_of_each_machine_is_kept_and_published() {
    let store = Store::start();
    let Some(mut c) = Coordinator::start(&[
        "--publish-url",
        &store.url,
        PUBLISH_OFTEN[0],
        PUBLISH_OFTEN[1],
        "--health-interval-seconds",
        "1",
        "--machine-history-seconds",
        "2",
    ]) else {
        return;
    };
    let started = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    let (worker_id, session) = register_named(&c, "worker-one");
    let say = |c: &Coordinator, free: i64| {
        let (status, _) = c.worker("/worker/v1/claim", &session, machine_health(free));
        assert_eq!(status, 200);
    };
    say(&c, ROOMY);
    let machine = store.wait_for("the worker with the name of its machine", |store| {
        let workers = store.json("data/workers.json")?;
        let worker = workers.get("workers")?.as_array()?.first()?.clone();
        (worker.get("worker_id")?.as_i64() == Some(worker_id))
            .then(|| str_of(&worker, "machine").to_string())
    });
    assert_eq!(machine.len(), 16);
    assert!(machine.bytes().all(|b| b.is_ascii_hexdigit()));

    // A day of samples, one for each sample the coordinator takes.
    let day = store.wait_for("a few samples of the machine", |store| {
        let day = store.json(&format!("data/machines/{machine}/day.json"))?;
        (day.get("rows")?.as_array()?.len() >= 3).then_some(day)
    });
    assert_eq!(str_of(&day, "name"), "builder");
    assert_eq!(str_of(&day, "pool"), "release");
    assert_eq!(day.get("interval_seconds").unwrap().as_i64(), Some(1));
    assert_eq!(
        day.get("columns").unwrap().to_json(),
        r#"["at","load1","cpu_percent","memory_available_bytes","disk_free_bytes:/work"]"#
    );
    let row = day.get("rows").unwrap().as_array().unwrap()[0]
        .as_array()
        .unwrap()
        .to_vec();
    assert_eq!(
        Value::Array(row[1..].to_vec()).to_json(),
        "[1.25,null,8000000000,60000000000]"
    );
    // A new registration of the same worker keeps the same history.
    let month_key = format!("data/machines/{machine}/month.json");
    let month = store.wait_for("the 30 days of the machine", |store| store.json(&month_key));
    assert!(month.get("rows").unwrap().as_array().unwrap().is_empty());
    let system = store.wait_for("the 30 days of the system", |store| {
        store.json("data/health-month.json")
    });
    assert!(system.get("rows").unwrap().as_array().unwrap().is_empty());

    // The hour before this one is summarized once it is over. Samples
    // from that hour are put in by hand, as if the coordinator had run
    // then, and it is started again.
    let unix = || {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64
    };
    if unix() % 3600 > 3560 {
        thread::sleep(Duration::from_secs(45));
    }
    c.stop();
    let hour = unix() / 3600 * 3600 - 3600;
    if started < hour + 3600 {
        // The hour turned while this test ran, so the hour before this
        // one holds its own samples too, and the numbers below would not
        // be the only ones in it.
        eprintln!("skipped the summary of an hour: the hour turned during the test");
        return;
    }
    let config = ci_postgres::Config::parse(&c.database_url).unwrap();
    let mut connection = ci_postgres::Connection::connect(&config).unwrap();
    for (minute, queued, load, free) in [(1, 4, 0.5, 400), (2, 8, 1.5, 200)] {
        let at = hour + minute * 60;
        connection
            .execute(
                "INSERT INTO health_samples (at, sample) VALUES (to_timestamp($1::bigint), $2)",
                &[
                    at.into(),
                    format!("[{at},{queued},0,1,0,{load},1000,2000,3000,4000,2,0.5,0]")
                        .as_str()
                        .into(),
                ],
            )
            .unwrap();
        connection
            .execute(
                "INSERT INTO machine_samples (machine, at, sample) VALUES ($1, $2, $3)",
                &[
                    machine.as_str().into(),
                    at.into(),
                    format!(r#"[{load},null,500,[["/work",{free}]]]"#)
                        .as_str()
                        .into(),
                ],
            )
            .unwrap();
    }
    drop(connection);
    c.process = Some(c.spawn());
    c.wait_until_listening();
    say(&c, ROOMY);
    let system = store.wait_for("the hour of the system", |store| {
        let system = store.json("data/health-month.json")?;
        (!system.get("rows")?.as_array()?.is_empty()).then_some(system)
    });
    assert_eq!(system.get("interval_seconds").unwrap().as_i64(), Some(3600));
    assert_eq!(system.get("columns").unwrap().as_array().unwrap().len(), 13);
    assert_eq!(
        system.get("rows").unwrap().to_json(),
        format!(
            "[[{hour},[4,6,8],[0,0,0],[1,1,1],[0,0,0],[0.5,1,1.5],[1000,1000,1000],\
             [2000,2000,2000],[3000,3000,3000],[4000,4000,4000],[2,2,2],[0.5,0.5,0.5],[0,0,0]]]"
        )
    );
    let month = store.wait_for("the hour of the machine", |store| {
        let month = store.json(&month_key)?;
        (!month.get("rows")?.as_array()?.is_empty()).then_some(month)
    });
    assert_eq!(month.get("interval_seconds").unwrap().as_i64(), Some(3600));
    assert_eq!(
        month.get("columns").unwrap().to_json(),
        r#"["at","load1","cpu_percent","memory_available_bytes","disk_free_bytes:/work"]"#
    );
    assert_eq!(
        month.get("rows").unwrap().to_json(),
        format!("[[{hour},[0.5,1,1.5],null,[500,500,500],[200,300,400]]]")
    );
}

/// Creates a token of the admin API and returns it with its number.
fn create_token(
    c: &Coordinator,
    name: &str,
    class: &str,
    lists: &[(&str, &[&str])],
) -> (i64, String) {
    let mut body = vec![("name", Value::from(name)), ("class", Value::from(class))];
    for (member, items) in lists {
        body.push((*member, Value::strings(items.iter())));
    }
    let (status, reply) = c.admin("POST", "/admin/v1/admin-tokens", Some(Value::object(body)));
    assert_eq!(status, 201, "{reply:?}");
    (
        reply.get("token_id").unwrap().as_i64().unwrap(),
        str_of(&reply, "token").to_string(),
    )
}

/// A template whose job is the one the other tests submit.
fn template(pools: &[&str]) -> Value {
    Value::object([
        ("description", Value::from("A test job")),
        ("os", Value::from("linux")),
        ("arch", Value::from("amd64")),
        ("pools", Value::strings(pools.iter())),
        (
            "parameters",
            Value::Array(vec![
                Value::object([("name", Value::from("branch"))]),
                Value::object([
                    ("name", Value::from("build_type")),
                    ("type", Value::from("choice")),
                    ("choices", Value::strings(["Debug", "Release"])),
                    ("default", Value::from("Release")),
                ]),
            ]),
        ),
        ("job", description()),
    ])
}

/// Calls the admin API with a token of its own.
fn as_token(
    c: &Coordinator,
    token: &str,
    method: &str,
    path: &str,
    body: Option<Value>,
) -> (u16, Value) {
    c.json(&c.admin_url, method, path, Some(token), body)
}

#[test]
fn each_class_is_refused_everything_outside_its_list() {
    let Some(c) = Coordinator::start(&[]) else {
        return;
    };
    let (status, reply) = c.admin("PUT", "/admin/v1/templates/ci", Some(template(&["ci"])));
    assert_eq!(status, 200, "{reply:?}");
    let (_, submitter) = create_token(
        &c,
        "a submitter",
        "submitter",
        &[("pools", &["ci"]), ("templates", &["ci"])],
    );
    let (_, operator) = create_token(&c, "an operator", "operator", &[]);
    let own = {
        let body = Value::object([(
            "parameters",
            Value::object([("branch", Value::from("main"))]),
        )]);
        let (status, reply) = as_token(
            &c,
            &submitter,
            "POST",
            "/admin/v1/templates/ci/jobs",
            Some(body),
        );
        assert_eq!(status, 201, "{reply:?}");
        reply.get("job_id").unwrap().as_i64().unwrap()
    };
    let job = |rest: &str| format!("/admin/v1/jobs/{own}{rest}");

    // Every call there is, with the least class that may make it.
    let calls: Vec<(&str, String, &str)> = vec![
        ("GET", "/admin/v1/whoami".into(), "submitter"),
        ("GET", "/admin/v1/templates".into(), "submitter"),
        ("GET", "/admin/v1/templates/ci".into(), "submitter"),
        ("GET", job(""), "submitter"),
        ("GET", job("/log"), "submitter"),
        ("GET", job("/artifacts/none"), "submitter"),
        ("POST", job("/rerun"), "submitter"),
        ("POST", job("/cancel"), "submitter"),
        ("GET", "/admin/v1/workers".into(), "operator"),
        ("GET", "/admin/v1/pools".into(), "operator"),
        ("GET", "/admin/v1/alerts".into(), "operator"),
        ("GET", "/admin/v1/calls".into(), "operator"),
        ("GET", "/admin/v1/files".into(), "operator"),
        ("GET", "/admin/v1/reconciler".into(), "operator"),
        ("GET", "/admin/v1/archive/rolling".into(), "operator"),
        ("GET", "/admin/v1/repositories/none".into(), "operator"),
        (
            "GET",
            "/admin/v1/repositories/none/stages/testing".into(),
            "operator",
        ),
        ("GET", "/admin/v1/promotions/stages/main".into(), "operator"),
        ("GET", "/admin/v1/promotions/1".into(), "operator"),
        ("POST", "/admin/v1/workers/999/drain".into(), "operator"),
        (
            "POST",
            "/admin/v1/workers/999/disconnect".into(),
            "operator",
        ),
        ("POST", "/admin/v1/workers/999/reconnect".into(), "operator"),
        ("POST", "/admin/v1/pools/ci/pause".into(), "operator"),
        ("POST", "/admin/v1/pools/ci/resume".into(), "operator"),
        ("POST", "/admin/v1/reconciler/rebuild".into(), "operator"),
        (
            "POST",
            "/admin/v1/reconciler/tools/rebuild".into(),
            "operator",
        ),
        ("POST", "/admin/v1/reconciler/intake".into(), "operator"),
        (
            "POST",
            "/admin/v1/reconciler/targets/none/hold".into(),
            "operator",
        ),
        ("POST", "/admin/v1/alerts/test".into(), "operator"),
        ("GET", "/admin/v1/admin-tokens".into(), "admin"),
        ("POST", "/admin/v1/admin-tokens".into(), "admin"),
        ("POST", "/admin/v1/admin-tokens/999/revoke".into(), "admin"),
        ("POST", "/admin/v1/worker-tokens".into(), "admin"),
        ("POST", "/admin/v1/worker-tokens/999/revoke".into(), "admin"),
        ("PUT", "/admin/v1/templates/other".into(), "admin"),
        ("DELETE", "/admin/v1/templates/other".into(), "admin"),
        ("PUT", "/admin/v1/files/some-file".into(), "admin"),
        ("DELETE", "/admin/v1/files/some-file".into(), "admin"),
        ("POST", "/admin/v1/jobs".into(), "admin"),
        ("PUT", "/admin/v1/reconciler".into(), "admin"),
        ("POST", "/admin/v1/archive".into(), "admin"),
        ("POST", "/admin/v1/repositories".into(), "admin"),
        (
            "POST",
            "/admin/v1/repositories/none/revisions".into(),
            "admin",
        ),
        (
            "POST",
            "/admin/v1/repositories/none/publish".into(),
            "admin",
        ),
        ("POST", "/admin/v1/promotions".into(), "admin"),
        ("POST", "/admin/v1/no/such/call".into(), "admin"),
    ];
    let rank = |class: &str| {
        ["submitter", "operator", "admin"]
            .iter()
            .position(|c| *c == class)
            .unwrap()
    };
    let empty = || Some(Value::object::<&str>([]));
    for (method, path, need) in &calls {
        for (class, token) in [("submitter", &submitter), ("operator", &operator)] {
            let body = if *method == "GET" { None } else { empty() };
            let text = body.map(|b| b.to_json());
            let (status, bytes) = c.call(
                &c.admin_url,
                method,
                path,
                Some(token),
                text.as_deref().map(str::as_bytes),
            );
            // A log or an artifact is not JSON.
            let reply = ci_json::parse_bytes(&bytes).unwrap_or(Value::Null);
            if rank(class) < rank(need) {
                assert_eq!(status, 403, "{method} {path} as {class}: {reply:?}");
                assert_eq!(
                    str_of(&reply, "error"),
                    format!(
                        "this call needs {} token; this is {} token",
                        if *need == "admin" {
                            "an admin"
                        } else {
                            "an operator"
                        },
                        if class == "submitter" {
                            "a submitter"
                        } else {
                            "an operator"
                        },
                    )
                );
            } else {
                // Whatever else it is answered with, it is let through.
                assert!(
                    status != 403 && status != 401,
                    "{method} {path} as {class}: {status} {reply:?}"
                );
            }
        }
    }

    // What was refused changed nothing.
    let (_, tokens) = c.admin("GET", "/admin/v1/admin-tokens", None);
    assert_eq!(tokens.get("tokens").unwrap().as_array().unwrap().len(), 3);
    let (_, workers) = c.admin("GET", "/admin/v1/workers", None);
    assert!(workers
        .get("workers")
        .unwrap()
        .as_array()
        .unwrap()
        .is_empty());
    assert_eq!(c.admin("GET", "/admin/v1/templates/other", None).0, 404);

    // Who did what is kept, the refused calls among it.
    let (status, reply) = as_token(&c, &operator, "GET", "/admin/v1/calls?limit=1000", None);
    assert_eq!(status, 200);
    let kept = reply.get("calls").unwrap().as_array().unwrap();
    let found = |method: &str, path: &str, name: &str, status: i64| {
        kept.iter().any(|call| {
            str_of(call, "method") == method
                && str_of(call, "path") == path
                && str_of(call, "token_name") == name
                && call.get("status").unwrap().as_i64() == Some(status)
        })
    };
    assert!(found("POST", "/admin/v1/worker-tokens", "a submitter", 403));
    assert!(found("POST", "/admin/v1/promotions", "an operator", 403));
    assert!(found(
        "POST",
        "/admin/v1/pools/ci/pause",
        "an operator",
        200
    ));
    assert!(found(
        "POST",
        "/admin/v1/templates/ci/jobs",
        "a submitter",
        201
    ));
    assert!(
        kept.iter().all(|call| str_of(call, "method") != "GET"),
        "a plain read was kept"
    );

    // A token says what it is.
    let (_, me) = as_token(&c, &submitter, "GET", "/admin/v1/whoami", None);
    assert_eq!(str_of(&me, "class"), "submitter");
    assert_eq!(me.get("pools").unwrap().to_json(), r#"["ci"]"#);
    assert_eq!(me.get("templates").unwrap().to_json(), r#"["ci"]"#);

    // A token is made with a class that exists, and only a submitter's
    // names pools and templates.
    let make = |body: Value| c.admin("POST", "/admin/v1/admin-tokens", Some(body)).0;
    let named = |class: &str| vec![("name", Value::from("x")), ("class", Value::from(class))];
    assert_eq!(make(Value::object(named("root"))), 400);
    assert_eq!(make(Value::object(named("submitter"))), 400);
    let mut limited = named("operator");
    limited.push(("pools", Value::strings(["ci"])));
    assert_eq!(make(Value::object(limited)), 400);
}

#[test]
fn a_submitter_starts_jobs_from_its_templates_and_touches_only_its_own() {
    let Some(c) = Coordinator::start(&[]) else {
        return;
    };
    for name in ["ci", "nightly"] {
        let (status, reply) = c.admin(
            "PUT",
            &format!("/admin/v1/templates/{name}"),
            Some(template(&["ci", "big"])),
        );
        assert_eq!(status, 200, "{reply:?}");
    }
    let lists: &[(&str, &[&str])] = &[("pools", &["ci"]), ("templates", &["ci"])];
    let (one_id, one) = create_token(&c, "submitter one", "submitter", lists);
    let (_, two) = create_token(&c, "submitter two", "submitter", lists);
    let (_, operator) = create_token(&c, "an operator", "operator", &[]);
    let start = |token: &str, template: &str, body: Value| {
        as_token(
            &c,
            token,
            "POST",
            &format!("/admin/v1/templates/{template}/jobs"),
            Some(body),
        )
    };
    let with = |pool: Option<&str>, parameters: &[(&str, Value)]| {
        let mut body = vec![("parameters", Value::object(parameters.iter().cloned()))];
        if let Some(pool) = pool {
            body.push(("pool", Value::from(pool)));
        }
        Value::object(body)
    };
    let branch = |name: &str| [("branch", Value::from(name))];

    // It sees its own template only, and not the job behind it.
    let (_, listed) = as_token(&c, &one, "GET", "/admin/v1/templates", None);
    let listed = listed.get("templates").unwrap().as_array().unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(str_of(&listed[0], "name"), "ci");
    assert!(listed[0].get("job").is_none());
    let (status, shown) = as_token(&c, &one, "GET", "/admin/v1/templates/ci", None);
    assert_eq!(status, 200);
    assert!(shown.get("job").is_none());
    assert_eq!(
        as_token(&c, &one, "GET", "/admin/v1/templates/nightly", None).0,
        403
    );
    let (_, shown) = as_token(&c, &operator, "GET", "/admin/v1/templates/ci", None);
    assert!(shown.get("job").is_some());

    // What it may not start.
    let (status, reply) = start(&one, "nightly", with(None, &branch("main")));
    assert_eq!(
        (status, str_of(&reply, "error")),
        (403, "this token may not use this template")
    );
    let (status, reply) = start(&one, "ci", with(Some("big"), &branch("main")));
    assert_eq!(
        (status, str_of(&reply, "error")),
        (403, "this token may not start jobs in pool big")
    );
    let (status, reply) = start(&one, "ci", with(Some("release"), &branch("main")));
    assert_eq!(
        (status, str_of(&reply, "error")),
        (400, "this template runs in: ci, big")
    );
    let (status, reply) = start(&one, "ci", with(None, &[]));
    assert_eq!(
        (status, str_of(&reply, "error")),
        (400, "parameter \"branch\" is required")
    );
    let (status, reply) = start(
        &one,
        "ci",
        with(
            None,
            &[
                ("branch", Value::from("main")),
                ("image", Value::from("evil")),
            ],
        ),
    );
    assert_eq!(
        (status, str_of(&reply, "error")),
        (400, "this template has no parameter \"image\"")
    );
    assert_eq!(start(&one, "none", with(None, &branch("main"))).0, 403);
    assert_eq!(start(&operator, "none", with(None, &branch("main"))).0, 404);

    // What it may: the job runs in the first pool of the template, with
    // what was given and the defaults as its parameters.
    let (status, reply) = start(&one, "ci", with(None, &branch("feature/x")));
    assert_eq!(status, 201, "{reply:?}");
    let job_id = reply.get("job_id").unwrap().as_i64().unwrap();
    let (status, state) = as_token(&c, &one, "GET", &format!("/admin/v1/jobs/{job_id}"), None);
    assert_eq!(status, 200);
    assert_eq!(str_of(&state, "pool"), "ci");
    assert_eq!(str_of(&state, "template"), "ci");
    assert_eq!(state.get("submitted_by").unwrap().as_i64(), Some(one_id));
    assert_eq!(str_of(&state, "submitted_by_name"), "submitter one");
    let session = c.register("ci", "linux", "amd64");
    let (_, claimed) = c.worker("/worker/v1/claim", &session, Value::object::<&str>([]));
    let claimed = claimed.get("job").unwrap();
    assert_eq!(claimed.get("job_id").unwrap().as_i64(), Some(job_id));
    assert_eq!(
        claimed
            .get("description")
            .unwrap()
            .get("parameters")
            .unwrap()
            .to_json(),
        r#"{"branch":"feature/x","build_type":"Release"}"#
    );

    // Another submitter may not look at it, cancel it or run it again.
    let path = |rest: &str| format!("/admin/v1/jobs/{job_id}{rest}");
    for (method, rest) in [
        ("GET", ""),
        ("GET", "/log"),
        ("POST", "/cancel"),
        ("POST", "/rerun"),
    ] {
        let (status, reply) = as_token(&c, &two, method, &path(rest), None);
        assert_eq!(status, 403, "{method} {rest}: {reply:?}");
        assert_eq!(
            str_of(&reply, "error"),
            "this job was not started with this token"
        );
    }
    assert_eq!(
        as_token(&c, &two, "GET", "/admin/v1/jobs/99999", None).0,
        404
    );
    assert!(!c
        .status(job_id)
        .get("cancel_requested")
        .unwrap()
        .as_bool()
        .unwrap());

    // Its own it may run again and cancel; the new job is its own too.
    let (status, reply) = as_token(&c, &one, "POST", &path("/rerun"), None);
    assert_eq!(status, 201, "{reply:?}");
    let again = reply.get("job_id").unwrap().as_i64().unwrap();
    let state = c.status(again);
    assert_eq!(state.get("rerun_of").unwrap().as_i64(), Some(job_id));
    assert_eq!(state.get("submitted_by").unwrap().as_i64(), Some(one_id));
    assert_eq!(str_of(&state, "template"), "ci");
    assert_eq!(str_of(&state, "pool"), "ci");
    let (status, state) = as_token(&c, &one, "POST", &path("/cancel"), None);
    assert_eq!(status, 200);
    assert_eq!(state.get("cancel_requested").unwrap().as_bool(), Some(true));

    // An operator may do both to any job. The copy is then the
    // operator's, so the submitter may not touch it.
    let (status, reply) = as_token(
        &c,
        &operator,
        "POST",
        &format!("/admin/v1/jobs/{again}/rerun"),
        None,
    );
    assert_eq!(status, 201, "{reply:?}");
    let third = reply.get("job_id").unwrap().as_i64().unwrap();
    assert_eq!(
        as_token(
            &c,
            &one,
            "POST",
            &format!("/admin/v1/jobs/{third}/cancel"),
            None
        )
        .0,
        403
    );
    assert_eq!(
        as_token(
            &c,
            &operator,
            "POST",
            &format!("/admin/v1/jobs/{again}/cancel"),
            None
        )
        .0,
        200
    );

    // Once the template is gone, the submitter cannot run its job again.
    assert_eq!(c.admin("DELETE", "/admin/v1/templates/ci", None).0, 200);
    let (status, reply) = as_token(&c, &one, "POST", &path("/rerun"), None);
    assert_eq!(
        (status, str_of(&reply, "error")),
        (403, "this token may no longer use this template")
    );

    // A job of the reconciler is not run again this way.
    let config = ci_postgres::Config::parse(&c.database_url).unwrap();
    let mut connection = ci_postgres::Connection::connect(&config).unwrap();
    connection
        .execute(
            "UPDATE jobs SET by_reconciler = true WHERE id = $1",
            &[third.into()],
        )
        .unwrap();
    let (status, reply) = c.admin("POST", &format!("/admin/v1/jobs/{third}/rerun"), None);
    assert_eq!(status, 409, "{reply:?}");

    // A template that could not be queued is refused when it is stored.
    let mut bad = template(&["ci"]);
    if let Value::Object(members) = &mut bad {
        members.retain(|(name, _)| name != "job");
        members.push((
            "job".to_string(),
            Value::object([("command", Value::strings(["run"]))]),
        ));
    }
    let (status, reply) = c.admin("PUT", "/admin/v1/templates/bad", Some(bad));
    assert_eq!(status, 400, "{reply:?}");
    assert!(
        str_of(&reply, "error").starts_with("job description:"),
        "{reply:?}"
    );
}

#[test]
fn a_disconnected_workers_job_is_run_again_by_another_worker() {
    let Some(c) = Coordinator::start(&["--lease-seconds", "600", "--retry-backoff-seconds", "1"])
    else {
        return;
    };
    let (status, reply) = c.admin(
        "POST",
        "/admin/v1/worker-tokens",
        Some(Value::object([
            ("name", Value::from("builder")),
            ("pool", Value::from("release")),
        ])),
    );
    assert_eq!(status, 201, "{reply:?}");
    let enrolment = str_of(&reply, "token").to_string();
    let register = |identity: &str| {
        c.worker(
            "/worker/v1/register",
            &enrolment,
            Value::object([
                ("protocol_version", Value::Int(1)),
                ("os", Value::from("linux")),
                ("arch", Value::from("amd64")),
                ("identity", Value::from(identity)),
            ]),
        )
    };
    let registered = |identity: &str| {
        let (status, reply) = register(identity);
        assert_eq!(status, 200, "{reply:?}");
        (
            reply.get("worker_id").unwrap().as_i64().unwrap(),
            str_of(&reply, "session_token").to_string(),
        )
    };
    let (hung_id, hung) = registered("hung");
    let (_, healthy) = registered("healthy");
    let (_, operator) = create_token(&c, "an operator", "operator", &[]);

    let job_id = c.submit("release", "linux", "amd64");
    let first = c.claim(&hung).unwrap();
    assert_eq!(first, (job_id, 1));
    assert_eq!(c.report(&hung, first, 0, b"attempt one\n").0, "continue");

    // An operator cuts the worker off. Its lease had ten minutes to run;
    // the job goes back to the queue all the same.
    let started = Instant::now();
    let (status, reply) = as_token(
        &c,
        &operator,
        "POST",
        &format!("/admin/v1/workers/{hung_id}/disconnect"),
        None,
    );
    assert_eq!(status, 200, "{reply:?}");
    assert_eq!(reply.get("job_id").unwrap().as_i64(), Some(job_id));
    let second = c.claim_eventually(&healthy);
    assert_eq!(second, (job_id, 2), "the same job, as a new attempt");
    assert!(
        started.elapsed() < Duration::from_secs(15),
        "the job waited {:?}",
        started.elapsed()
    );

    // The worker that was cut off is refused everything, and cannot
    // register again under its name.
    let empty = || Value::object::<&str>([]);
    assert_eq!(c.worker("/worker/v1/claim", &hung, empty()).0, 401);
    let report = Value::object([
        ("job_id", Value::Int(job_id)),
        ("attempt", Value::Int(1)),
        ("log_offset", Value::Int(12)),
        ("log_base64", Value::from(base64_encode(b"late\n"))),
    ]);
    assert_eq!(c.worker("/worker/v1/report", &hung, report).0, 401);
    let (status, reply) = register("hung");
    assert_eq!(status, 403, "{reply:?}");
    assert_eq!(
        str_of(&reply, "error"),
        "this worker was disconnected; an operator must reconnect it"
    );
    // Another worker under the same token is not held back.
    assert_eq!(register("another").0, 200);

    // It is listed as disconnected.
    let (_, listed) = c.admin("GET", "/admin/v1/workers", None);
    let listed = listed.get("workers").unwrap().as_array().unwrap();
    let cut_off: Vec<i64> = listed
        .iter()
        .filter(|w| w.get("disconnected").unwrap().as_bool() == Some(true))
        .map(|w| w.get("worker_id").unwrap().as_i64().unwrap())
        .collect();
    assert_eq!(cut_off, [hung_id]);

    // The other worker finishes the job.
    assert_eq!(c.finish(&healthy, second, "success", vec![]).0, 200);
    assert_eq!(
        str_of(&c.wait_for_state(job_id, "finished"), "outcome"),
        "success"
    );

    // Reconnected, it registers again and takes jobs.
    let path = format!("/admin/v1/workers/{hung_id}/reconnect");
    assert_eq!(as_token(&c, &operator, "POST", &path, None).0, 200);
    assert_eq!(as_token(&c, &operator, "POST", &path, None).0, 404);
    let (_, back) = registered("hung");
    let next = c.submit("release", "linux", "amd64");
    assert_eq!(c.claim(&back), Some((next, 1)));
}

#[test]
fn a_paused_pool_gives_out_no_jobs() {
    let Some(c) = Coordinator::start(&[]) else {
        return;
    };
    let paused = c.register("release", "linux", "amd64");
    let other = c.register("ci", "linux", "amd64");
    let (_, operator) = create_token(&c, "an operator", "operator", &[]);
    let running = c.submit("release", "linux", "amd64");
    let waiting = c.submit("release", "linux", "amd64");
    let elsewhere = c.submit("ci", "linux", "amd64");
    let first = c.claim(&paused).unwrap();
    assert_eq!(first, (running, 1));

    let pause = |action: &str| {
        as_token(
            &c,
            &operator,
            "POST",
            &format!("/admin/v1/pools/release/{action}"),
            None,
        )
    };
    assert_eq!(pause("pause").0, 200);
    assert_eq!(pause("pause").0, 200, "pausing twice is not an error");
    // The pool gives out nothing; the job that runs goes on to its end.
    assert_eq!(c.claim(&paused), None);
    assert_eq!(c.report(&paused, first, 0, b"still going\n").0, "continue");
    assert_eq!(c.finish(&paused, first, "success", vec![]).0, 200);
    assert_eq!(c.claim(&paused), None);
    assert_eq!(str_of(&c.status(waiting), "state"), "queued");
    // Another pool is not touched.
    assert_eq!(c.claim(&other), Some((elsewhere, 1)));

    let (_, listed) = as_token(&c, &operator, "GET", "/admin/v1/pools", None);
    let listed = listed.get("pools").unwrap().as_array().unwrap();
    let state: Vec<(&str, bool)> = listed
        .iter()
        .map(|p| {
            (
                str_of(p, "pool"),
                p.get("paused").unwrap().as_bool().unwrap(),
            )
        })
        .collect();
    assert_eq!(state, [("ci", false), ("release", true)]);
    assert_eq!(str_of(&listed[1], "paused_by"), "an operator");

    // A pause outlives a restart.
    let mut c = c;
    c.restart();
    assert_eq!(c.claim(&paused), None);

    let (_, operator) = create_token(&c, "another operator", "operator", &[]);
    let path = "/admin/v1/pools/release/resume";
    assert_eq!(as_token(&c, &operator, "POST", path, None).0, 200);
    assert_eq!(c.claim(&paused), Some((waiting, 1)));
}

#[test]
fn the_admin_api_closes_on_an_address_that_was_refused_too_often() {
    let Some(c) = Coordinator::start(&["--admin-refused-per-minute", "3"]) else {
        return;
    };
    let good = c.admin_token();
    let session = c.register("release", "linux", "amd64");
    let try_call = |token: Option<&str>| -> Option<u16> {
        let url = Url::parse(&format!("{}/admin/v1/whoami", c.admin_url)).unwrap();
        let host = url.host_header();
        let authorization = token.map(|t| format!("Bearer {t}"));
        let mut request = Request::new("GET", &url.target, &host);
        if let Some(value) = &authorization {
            request = request.header("Authorization", value);
        }
        Connector::plain_only()
            .send(&url, request)
            .ok()
            .map(|response| response.status)
    };
    // Good calls, and calls a class is refused, never count.
    for _ in 0..10 {
        assert_eq!(try_call(Some(&good)), Some(200));
    }
    // No token, a made-up one, and one of the right shape that is unknown.
    let unknown = "0123456789abcdef".repeat(4);
    for token in [None, Some("not-a-token"), Some(unknown.as_str())] {
        assert_eq!(try_call(token), Some(401));
        // The count is kept after the reply is sent.
        thread::sleep(Duration::from_millis(100));
    }
    // From now on the address is not heard at all, even with the right
    // token: the connection is closed before anything is read.
    assert_eq!(try_call(Some(&good)), None);
    assert_eq!(try_call(None), None);
    // The worker API is not affected.
    assert_eq!(c.claim(&session), None);
}

#[test]
fn the_admin_api_speaks_tls_when_given_a_certificate() {
    let fixtures = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../net/tests/fixtures");
    let cert = fixtures.join("server.pem");
    let key = fixtures.join("server.key");
    let Some(c) = Coordinator::start(&[
        "--admin-tls-cert",
        cert.to_str().unwrap(),
        "--admin-tls-key",
        key.to_str().unwrap(),
    ]) else {
        return;
    };
    let token = c.admin_token();
    let authorization = format!("Bearer {token}");
    let call = |connector: &Connector, scheme: &str| -> Option<u16> {
        let url = Url::parse(&format!(
            "{scheme}://localhost:{}/admin/v1/whoami",
            c.admin_port
        ))
        .unwrap();
        let host = url.host_header();
        let request =
            Request::new("GET", &url.target, &host).header("Authorization", &authorization);
        connector.send(&url, request).ok().map(|r| r.status)
    };
    let trusting = Connector::with_ca_file(&fixtures.join("ca.pem")).unwrap();
    assert_eq!(call(&trusting, "https"), Some(200));
    // Not to a client that does not know the authority, and not in the
    // clear.
    let other = Connector::with_ca_file(&fixtures.join("other-ca.pem")).unwrap();
    assert_eq!(call(&other, "https"), None);
    assert_ne!(call(&Connector::plain_only(), "http"), Some(200));
}

#[test]
fn only_the_site_may_call_the_admin_api_from_a_browser() {
    let store = Store::start();
    let Some(c) = Coordinator::start(&[
        "--publish-url",
        &store.url,
        PUBLISH_OFTEN[0],
        PUBLISH_OFTEN[1],
        "--site-url",
        "https://Build.Example.org/site/",
        "--api-url",
        "https://api.example.org/",
    ]) else {
        return;
    };
    let good = c.admin_token();
    let site = "https://build.example.org";
    // The status of a call and the headers a browser decides by.
    let call = |method: &str, path: &str, origin: Option<&str>, token: Option<&str>| {
        let url = Url::parse(&format!("{}{path}", c.admin_url)).unwrap();
        let host = url.host_header();
        let authorization = token.map(|t| format!("Bearer {t}"));
        let mut request = Request::new(method, &url.target, &host);
        if let Some(origin) = origin {
            request = request.header("Origin", origin);
        }
        if let Some(value) = &authorization {
            request = request.header("Authorization", value);
        }
        let response = Connector::plain_only().send(&url, request).unwrap();
        let header = |name: &str| response.header(name).map(str::to_string);
        (
            response.status,
            header("access-control-allow-origin"),
            header("access-control-allow-methods"),
            header("access-control-allow-headers"),
        )
    };

    // What a browser asks first, which carries no token.
    let (status, origin, methods, headers) =
        call("OPTIONS", "/admin/v1/pools/ci/pause", Some(site), None);
    assert_eq!(status, 204);
    assert_eq!(origin.as_deref(), Some(site));
    assert_eq!(methods.as_deref(), Some("GET, POST"));
    assert_eq!(headers.as_deref(), Some("authorization, content-type"));
    // From anywhere else it is a call without a token, and no origin is
    // named, so a browser lets no page there read anything.
    for other in [
        Some("https://evil.example"),
        Some("https://build.example.org.evil.example"),
        Some("null"),
        None,
    ] {
        let (status, origin, methods, _) = call("OPTIONS", "/admin/v1/whoami", other, None);
        assert_eq!(status, 401, "{other:?}");
        assert_eq!((origin, methods), (None, None), "{other:?}");
    }

    // The call itself names the site's origin, whatever its answer.
    let (status, origin, _, _) = call("GET", "/admin/v1/whoami", Some(site), Some(&good));
    assert_eq!((status, origin.as_deref()), (200, Some(site)));
    let (status, origin, _, _) = call("GET", "/admin/v1/whoami", Some(site), None);
    assert_eq!((status, origin.as_deref()), (401, Some(site)));
    // A call from another origin is answered, as to any program with the
    // token, but the answer names no origin.
    let (status, origin, _, _) = call(
        "GET",
        "/admin/v1/whoami",
        Some("https://evil.example"),
        Some(&good),
    );
    assert_eq!((status, origin), (200, None));

    // The site is told where to send its calls.
    let site_document = store.wait_for("where the site sends its calls", |store| {
        store.json("data/site.json")
    });
    assert_eq!(str_of(&site_document, "api_url"), "https://api.example.org");

    // What is done is published in words, with who did it; what was
    // refused is not.
    let (_, operator) = create_token(&c, "an operator", "operator", &[]);
    assert_eq!(
        as_token(&c, &operator, "POST", "/admin/v1/pools/ci/pause", None).0,
        200
    );
    assert_eq!(
        as_token(&c, &operator, "POST", "/admin/v1/promotions", None).0,
        403
    );
    let calls = store.wait_for("who did what", |store| {
        let document = store.json("data/calls.json")?;
        let calls = document.get("calls")?.as_array()?.to_vec();
        calls
            .iter()
            .any(|call| str_of(call, "action") == "paused pool ci")
            .then_some(calls)
    });
    assert_eq!(str_of(&calls[0], "action"), "paused pool ci");
    assert_eq!(str_of(&calls[0], "token"), "an operator");
    assert_eq!(str_of(&calls[0], "class"), "operator");
    assert_eq!(
        str_of(&calls[1], "action"),
        "created operator token 2: an operator"
    );
    assert_eq!(calls.len(), 2);
    let paused = store.wait_for("the paused pool", |store| {
        let document = store.json("data/workers.json")?;
        let pools = document.get("paused_pools")?.as_array()?.to_vec();
        (!pools.is_empty()).then_some(pools)
    });
    assert_eq!(str_of(&paused[0], "pool"), "ci");
    assert_eq!(str_of(&paused[0], "by"), "an operator");

    // A job's record says who asked for it and from what.
    assert_eq!(
        c.admin(
            "PUT",
            "/admin/v1/templates/ci",
            Some(template(&["release"]))
        )
        .0,
        200
    );
    let body = Value::object([(
        "parameters",
        Value::object([("branch", Value::from("main"))]),
    )]);
    let (status, reply) = as_token(
        &c,
        &operator,
        "POST",
        "/admin/v1/templates/ci/jobs",
        Some(body),
    );
    assert_eq!(status, 201, "{reply:?}");
    let job_id = reply.get("job_id").unwrap().as_i64().unwrap();
    let session = c.register("release", "linux", "amd64");
    assert_eq!(c.claim(&session), Some((job_id, 1)));
    let record = store.job(job_id, "the running job", |record| {
        str_of(record, "state") == "running"
    });
    assert_eq!(str_of(&record, "submitted_by_name"), "an operator");
    assert_eq!(str_of(&record, "template"), "ci");
    assert_eq!(record.get("by_reconciler").unwrap().as_bool(), Some(false));
    assert!(record.get("rerun_of").unwrap().is_null());
}

/// A tar file of these files, as a build leaves its documentation.
fn tar_of(files: &[(&str, &[u8])]) -> Vec<u8> {
    let mut builder = ci_tar::Builder::new(Vec::new());
    for (path, data) in files {
        builder.append_file(path, 0o644, data).unwrap();
    }
    builder.finish().unwrap()
}

#[test]
fn a_target_leaves_out_what_it_cannot_build_and_keeps_the_documentation() {
    let key_path = std::env::temp_dir().join(format!("ros2ci-test-key-d-{}", std::process::id()));
    let key =
        ci_openpgp::SigningKey::generate("Test <test@example.invalid>", 1_795_000_000).unwrap();
    fs::write(&key_path, key.to_file_text()).unwrap();
    let repo_url = format!("http://127.0.0.1:{}", free_port());
    let store = Store::start();
    let pages = Store::start();
    let Some(c) = Coordinator::start(&[
        "--signing-key",
        key_path.to_str().unwrap(),
        "--reconcile-interval-seconds",
        "1",
        "--repo-listen",
        repo_url.strip_prefix("http://").unwrap(),
        "--publish-url",
        &store.url,
        "--publish-interval-seconds",
        "1",
        "--docs-publish-url",
        &pages.url,
        "--docs-url",
        "http://docs.example.invalid",
    ]) else {
        return;
    };
    let (status, reply) = c.admin(
        "POST",
        "/admin/v1/repositories",
        Some(Value::object([
            ("name", Value::from("test-apt")),
            ("format", Value::from("apt")),
            ("suite", Value::from("resolute")),
            ("version_suffix", Value::from("resolute")),
            ("architectures", Value::strings(["amd64"])),
            ("source_arch", Value::from("amd64")),
        ])),
    );
    assert_eq!(status, 201, "{reply:?}");

    // One target, which need not build every package and whose builds
    // also make the documentation.
    let place = |job: &str| {
        format!(
            r#"{{"pool": "release", "os": "linux", "arch": "amd64",
                "job": {{"image": "registry.example/{job}", "command": ["run"], "timeout_seconds": 60}}}}"#
        )
    };
    let config = format!(
        r#"{{"rosdistro": "rolling", "rosdistro_repository": "{}", "rosdistro_branch": "main",
            "rosdistro_files": "https://files.example.invalid/rosdistro", "poll_seconds": 10,
            "build_retries": 0, "retry_backoff_seconds": 1, "failed_retry_seconds": 0,
            "check": {}, "archive": {},
            "targets": [{{"name": "ubuntu", "repository": "test-apt",
                          "repository_url": "http://repo.example.invalid/test-apt",
                          "platform": {{"os": "ubuntu", "version": "resolute"}},
                          "unresolved_keys": "unsupported", "docs": true,
                          "names": ["ros-rolling-{{name}}"],
                          "pool": "release", "os": "linux", "arch": "amd64",
                          "job": {{"image": "registry.example/build", "command": ["run"],
                                   "timeout_seconds": 60}}}}]}}"#,
        serve_git_refs("c0ffee0000000000000000000000000000000002"),
        place("check"),
        place("archive"),
    );
    let (status, reply) = c.admin(
        "PUT",
        "/admin/v1/reconciler",
        Some(ci_json::parse(&config).unwrap()),
    );
    assert_eq!(status, 200, "{reply:?}");

    let session = c.register("release", "linux", "amd64");
    let next_job = || {
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            let (status, reply) = c.worker("/worker/v1/claim", &session, Value::object::<&str>([]));
            assert_eq!(status, 200, "{reply:?}");
            let job = reply.get("job").unwrap();
            if !job.is_null() {
                return (
                    (
                        job.get("job_id").unwrap().as_i64().unwrap(),
                        job.get("attempt").unwrap().as_i64().unwrap(),
                    ),
                    job.get("description")
                        .unwrap()
                        .get("parameters")
                        .unwrap()
                        .clone(),
                );
            }
            assert!(Instant::now() < deadline, "the reconciler queued nothing");
            thread::sleep(Duration::from_millis(200));
        }
    };
    let finish_with = |job: (i64, i64), outcome: &str, files: &[(&str, &[u8])]| {
        let mut listed = Vec::new();
        for (path, data) in files {
            let target = format!(
                "/worker/v1/jobs/{}/attempts/{}/artifacts/{path}",
                job.0, job.1
            );
            assert_eq!(
                c.call(&c.worker_url, "PUT", &target, Some(&session), Some(data))
                    .0,
                200
            );
            listed.push(Value::object([
                ("path", Value::from(*path)),
                ("size", Value::Int(data.len() as i64)),
                ("sha256", Value::from(hex_encode(&sha256(data)))),
            ]));
        }
        assert_eq!(c.finish(&session, job, outcome, listed).0, 200);
    };

    // The release: "base" with build settings for both package formats;
    // "vendor" with a key that has no rule on this platform, and
    // "needs_vendor" behind it; a group with a member that can be built
    // here and one that cannot; and "user", which depends on the group.
    let package = |name: &str, depends: &str, more: &str| {
        format!(
            r#"{{"name": "{name}", "path": "{name}", "version": "1.0.0", "build_type": "ament_cmake",
                 "depends": [{depends}], "test_depends": []{more}}}"#
        )
    };
    let packages = format!(
        "[{}]",
        [
            package(
                "base",
                r#""cmake""#,
                r#", "groups": [], "build": {"deb": {"cmake_args": ["-DA=ON"]},
                                             "rpm": {"compiler_flags": ["-O1"]}}"#
            ),
            package("vendor", r#""libfoo-dev""#, r#", "groups": []"#),
            package("needs_vendor", r#""vendor""#, r#", "groups": []"#),
            package("impl_a", r#""base""#, r#", "groups": ["impls"]"#),
            package("impl_b", r#""vendor""#, r#", "groups": ["impls"]"#),
            package("user", "", r#", "groups": [], "group_depends": ["impls"]"#),
        ]
        .join(", ")
    );
    let source_commit = "6".repeat(40);

    // The release check is told that this platform need not resolve
    // every key. It reports the key that does not resolve here, and one
    // for a platform no target has.
    let (job, parameters) = next_job();
    assert_eq!(str_of(&parameters, "job"), "release_check");
    let asked = parameters.get("targets").unwrap().as_array().unwrap();
    assert_eq!(asked.len(), 1);
    assert_eq!(str_of(&asked[0], "os"), "ubuntu");
    assert_eq!(asked[0].get("required").unwrap().as_bool(), Some(false));
    let results = format!(
        r#"{{"status": "success", "problems": [], "moved_tags": [], "unsupported": [
              {{"package": "vendor", "os": "ubuntu", "version": "resolute", "key": "libfoo-dev"}},
              {{"package": "base", "os": "rhel", "version": "10", "key": "libbar-devel"}}],
            "releases": [
              {{"repository": "repo", "url": "https://example.invalid/repo.git", "version": "1.0.0",
                "tag": "1.0.0", "commit": "{source_commit}", "state": "new", "skipped": [],
                "packages": {packages}}}]}}"#
    );
    finish_with(job, "success", &[("results.json", results.as_bytes())]);

    // The archive job is told the build settings, and its record says
    // them again.
    let (job, parameters) = next_job();
    assert_eq!(str_of(&parameters, "job"), "source_archive");
    assert_eq!(
        parameters.get("build").unwrap().to_json(),
        r#"{"base":{"deb":{"cmake_args":["-DA=ON"]},"rpm":{"compiler_flags":["-O1"]}}}"#
    );
    let tarball = b"the source";
    let record = format!(
        r#"{{"repository": "repo", "url": "https://example.invalid/repo.git", "version": "1.0.0",
            "tag": "1.0.0", "commit": "{source_commit}", "sha256": "{}", "skipped": [],
            "packages": {packages}}}"#,
        hex_encode(&sha256(tarball))
    );
    finish_with(
        job,
        "success",
        &[
            ("source.tar.gz", tarball),
            ("record.json", record.as_bytes()),
        ],
    );

    // A build: the package it must be for, and the documentation it
    // leaves, if any. Returns its job and its parameters.
    let build = |expected: &str, docs: Option<&[u8]>| {
        let (job, parameters) = next_job();
        assert_eq!(str_of(&parameters, "package"), expected);
        assert_eq!(parameters.get("docs").unwrap().as_bool(), Some(true));
        let revision = parameters.get("revision").unwrap().as_i64().unwrap();
        let metadata = format!(
            r#"{{"version": 1, "format": "deb", "packages": [{{"file": "packages/p.deb", "kind": "binary",
                "fields": [["Package", "ros-rolling-{}"], ["Version", "1.0.0-{revision}resolute"],
                           ["Architecture", "amd64"]]}}]}}"#,
            expected.replace('_', "-")
        );
        let pages_name = format!("docs/{expected}.tar");
        let mut files: Vec<(&str, &[u8])> = vec![
            ("packages/p.deb", expected.as_bytes()),
            ("repo-metadata.json", metadata.as_bytes()),
        ];
        if let Some(docs) = docs {
            files.push((&pages_name, docs));
        }
        finish_with(job, "success", &files);
        (job.0, parameters)
    };
    let package_rows = || {
        let (_, status) = c.admin("GET", "/admin/v1/reconciler", None);
        let distribution = &status.get("distributions").unwrap().as_array().unwrap()[0];
        let target = &distribution.get("targets").unwrap().as_array().unwrap()[0];
        target
            .get("packages")
            .unwrap()
            .as_array()
            .unwrap()
            .iter()
            .map(|p| {
                (
                    format!("{} {}", str_of(p, "package"), str_of(p, "state")),
                    str_of(p, "message").to_string(),
                )
            })
            .collect::<Vec<_>>()
    };
    let wait_for = |wanted: &[&str]| {
        let states =
            || -> Vec<String> { package_rows().into_iter().map(|(state, _)| state).collect() };
        let deadline = Instant::now() + Duration::from_secs(60);
        while states() != wanted {
            assert!(Instant::now() < deadline, "the packages are {:?}", states());
            thread::sleep(Duration::from_millis(200));
        }
    };
    let docs_held = || {
        let (status, reply) = c.admin("GET", "/admin/v1/docs", None);
        assert_eq!(status, 200, "{reply:?}");
        reply
            .get("docs")
            .unwrap()
            .as_array()
            .unwrap()
            .iter()
            .map(|d| {
                (
                    str_of(d, "package").to_string(),
                    d.get("job_id").unwrap().as_i64().unwrap(),
                    d.get("files").unwrap().as_i64().unwrap(),
                )
            })
            .collect::<Vec<_>>()
    };
    let wait_for_docs = |wanted: &[(&str, i64, i64)]| {
        let wanted: Vec<(String, i64, i64)> = wanted
            .iter()
            .map(|(package, job, files)| (package.to_string(), *job, *files))
            .collect();
        let deadline = Instant::now() + Duration::from_secs(60);
        while docs_held() != wanted {
            assert!(
                Instant::now() < deadline,
                "the documentation held is {:?}",
                docs_held()
            );
            thread::sleep(Duration::from_millis(200));
        }
    };

    // "base" is the only package that can be built at first: "user"
    // waits for the member of its group that is built here.
    let first = tar_of(&[
        ("index.html", b"<p>base, first</p>"),
        ("api/page.html", b"<p>a page</p>"),
    ]);
    let (base_job, parameters) = build("base", Some(&first));
    // Its job is given the settings for its own package format only.
    assert_eq!(
        parameters.get("build").unwrap().to_json(),
        r#"{"deb":{"cmake_args":["-DA=ON"]}}"#
    );
    // And the packages that are built for this target, with their
    // groups: the packaging lists the members of a group from these.
    let distribution = parameters.get("distribution").unwrap().as_array().unwrap();
    assert_eq!(distribution.len(), 1);
    assert_eq!(
        distribution[0].get("packages").unwrap().to_json(),
        r#"["base","impl_a","user"]"#
    );
    assert_eq!(
        distribution[0].get("groups").unwrap().to_json(),
        r#"{"impl_a":["impls"]}"#
    );

    // What cannot be built here says why, and so does what is behind it.
    wait_for(&[
        "base up_to_date",
        "impl_a queued",
        "impl_b unsupported",
        "needs_vendor unsupported",
        "user blocked",
        "vendor unsupported",
    ]);
    let rows = package_rows();
    let message = |package: &str| -> String {
        rows.iter()
            .find(|(state, _)| state.starts_with(&format!("{package} ")))
            .unwrap()
            .1
            .clone()
    };
    assert_eq!(
        message("vendor"),
        "the rosdep key libfoo-dev has no package on ubuntu resolute"
    );
    assert_eq!(
        message("impl_b"),
        "it depends on vendor, which is not built for this target"
    );
    assert_eq!(
        message("needs_vendor"),
        "it depends on vendor, which is not built for this target"
    );

    // The pages of "base" are kept, and stored where readers find them:
    // in a store of their own, not where the site is.
    wait_for_docs(&[("base", base_job, 2)]);
    let held = c.data_dir.join("docs/rolling/base");
    assert_eq!(
        fs::read(held.join("index.html")).unwrap(),
        b"<p>base, first</p>"
    );
    pages.wait_for("the pages of base", |pages| {
        pages
            .body("rolling/base/index.html")
            .filter(|_| pages.body("rolling/base/api/page.html").is_some())
    });
    assert!(store
        .keys()
        .iter()
        .all(|key| !key.starts_with("rolling/") && !key.contains("page.html")));
    let listed = store.wait_for("the list of documentation", |store| {
        store.json("data/docs.json").filter(|listed| {
            listed
                .get("rosdistros")
                .and_then(|r| r.get("rolling"))
                .is_some_and(|rolling| rolling.get("base").is_some())
        })
    });
    assert_eq!(str_of(&listed, "docs_url"), "http://docs.example.invalid");

    // A build that leaves no documentation is published all the same.
    // Then "user" is built, with one member of its group and not both.
    build("impl_a", None);
    build("user", None);
    wait_for(&[
        "base up_to_date",
        "impl_a up_to_date",
        "impl_b unsupported",
        "needs_vendor unsupported",
        "user up_to_date",
        "vendor unsupported",
    ]);
    // Testing gets what was built; what is not built here does not hold
    // it back.
    let testing = || {
        let (_, index) = c.call(
            &repo_url,
            "GET",
            "/test-apt/testing/dists/resolute/main/binary-amd64/Packages",
            None,
            None,
        );
        let mut listed: Vec<String> = String::from_utf8(index)
            .unwrap()
            .lines()
            .filter_map(|line| line.strip_prefix("Package: ros-rolling-"))
            .map(str::to_string)
            .collect();
        listed.sort();
        listed
    };
    let deadline = Instant::now() + Duration::from_secs(60);
    while testing() != ["base", "impl-a", "user"] {
        assert!(Instant::now() < deadline, "testing lists {:?}", testing());
        thread::sleep(Duration::from_millis(200));
    }
    assert_eq!(docs_held(), [("base".to_string(), base_job, 2)]);

    // The next build of "base" leaves other pages. They take the place
    // of the first ones, here and in the store.
    let rebuild_base = || {
        let (status, reply) = c.admin(
            "POST",
            "/admin/v1/reconciler/rebuild",
            Some(Value::object([("package", Value::from("base"))])),
        );
        assert_eq!(status, 200, "{reply:?}");
    };
    rebuild_base();
    let second = tar_of(&[("index.html", b"<p>base, second</p>")]);
    let (second_job, _) = build("base", Some(&second));
    wait_for_docs(&[("base", second_job, 1)]);
    assert!(!held.join("api/page.html").exists());
    pages.wait_for("the second pages of base", |pages| {
        pages
            .body("rolling/base/index.html")
            .filter(|body| body == b"<p>base, second</p>")
            .filter(|_| pages.body("rolling/base/api/page.html").is_none())
    });
    let (impl_a_job, _) = build("impl_a", Some(&tar_of(&[("index.html", b"<p>impl_a</p>")])));
    build("user", None);
    wait_for_docs(&[("base", second_job, 1), ("impl_a", impl_a_job, 1)]);

    // Documentation without a front page is not taken, and neither is a
    // file that is no tar file. The build is published, and the pages of
    // the build before stay.
    rebuild_base();
    build(
        "base",
        Some(&tar_of(&[("other.html", b"<p>no front page</p>")])),
    );
    build("impl_a", Some(b"not a tar file"));
    build("user", None);
    wait_for(&[
        "base up_to_date",
        "impl_a up_to_date",
        "impl_b unsupported",
        "needs_vendor unsupported",
        "user up_to_date",
        "vendor unsupported",
    ]);
    assert_eq!(
        docs_held(),
        [
            ("base".to_string(), second_job, 1),
            ("impl_a".to_string(), impl_a_job, 1)
        ]
    );
    assert_eq!(
        fs::read(held.join("index.html")).unwrap(),
        b"<p>base, second</p>"
    );
    assert!(!c.data_dir.join("docs/rolling/.new-base").exists());
    let _ = fs::remove_file(&key_path);
}

/// A stand-in for a forge's git server whose refs a test can move: it
/// answers the listing of refs with what the list holds at that moment.
fn serve_moving_refs(refs: Arc<Mutex<Vec<(String, String)>>>) -> String {
    use std::io::{Read, Write};
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let mut request = [0u8; 4096];
            let _ = stream.read(&mut request);
            let packet = |text: String| format!("{:04x}{text}", text.len() + 4);
            let listed = refs.lock().unwrap().clone();
            let mut body = vec![
                packet("# service=git-upload-pack\n".to_string()),
                "0000".to_string(),
                packet(format!("{} HEAD\0multi_ack\n", listed[0].0)),
            ];
            for (commit, name) in &listed {
                body.push(packet(format!("{commit} {name}\n")));
            }
            body.push("0000".to_string());
            let body = body.concat();
            let _ = stream.write_all(
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                )
                .as_bytes(),
            );
        }
    });
    format!("http://{address}/o/repo")
}

/// CI: a person starts a run of several changes together, each is
/// tested at the commit its pull request or branch is at, and the run
/// has passed when the job of every platform has.
#[test]
fn a_ci_run_tests_changes_together_on_every_platform() {
    let Some(c) = Coordinator::start(&["--reconcile-interval-seconds", "1"]) else {
        return;
    };
    let commit = |digit: &str| digit.repeat(40);
    let refs = |list: &[(&str, &str)]| {
        Arc::new(Mutex::new(
            list.iter()
                .map(|(digit, name)| (commit(digit), name.to_string()))
                .collect::<Vec<_>>(),
        ))
    };
    let a_refs = refs(&[("1", "refs/heads/main"), ("a", "refs/pull/7/head")]);
    let b_refs = refs(&[("2", "refs/heads/main"), ("b", "refs/heads/fix")]);
    let a = serve_moving_refs(Arc::clone(&a_refs));
    let b = serve_moving_refs(Arc::clone(&b_refs));
    let platform = |name: &str| {
        format!(
            r#"{{"name": "{name}", "pool": "pull-request", "os": "linux", "arch": "amd64",
                "job": {{"image": "registry.example/{name}", "command": ["run"],
                         "parameters": {{"rosdistro": "rolling"}}, "timeout_seconds": 60}}}}"#
        )
    };
    let settings = format!(
        r#"{{"definitions": [{{"name": "core",
              "repos_file": "https://files.example.invalid/core.repos",
              "repositories": ["{a}", "{b}"],
              "platforms": [{}, {}]}}]}}"#,
        platform("ubuntu"),
        platform("rhel")
    );
    assert_eq!(c.admin("GET", "/admin/v1/ci", None).0, 404);
    let (status, reply) = c.admin(
        "PUT",
        "/admin/v1/ci",
        Some(ci_json::parse(&settings).unwrap()),
    );
    assert_eq!(status, 200, "{reply:?}");
    let (status, reply) = c.admin(
        "PUT",
        "/admin/v1/ci",
        Some(ci_json::parse(r#"{"definitions": []}"#).unwrap()),
    );
    assert_eq!(status, 400, "{reply:?}");
    let (_, shown) = c.admin("GET", "/admin/v1/ci", None);
    let definition = &shown.get("definitions").unwrap().as_array().unwrap()[0];
    assert_eq!(str_of(definition, "name"), "core");
    assert_eq!(
        definition.get("platforms").unwrap().to_json(),
        r#"["ubuntu","rhel"]"#
    );

    let start = |body: String| {
        c.admin(
            "POST",
            "/admin/v1/ci/runs",
            Some(ci_json::parse(&body).unwrap()),
        )
    };
    let both = format!(
        r#"{{"definition": "core", "changes": [{{"repository": "{a}", "pull": 7}},
                                              {{"repository": "{b}.git", "branch": "fix"}}]}}"#
    );
    // What cannot be a run.
    assert_eq!(start(both.replace("core", "other")).0, 404);
    let (status, reply) = start(both.replace("\"pull\": 7", "\"pull\": 8"));
    assert_eq!(status, 400, "{reply:?}");
    assert!(str_of(&reply, "error").ends_with("has no ref refs/pull/8/head"));
    let (status, reply) = start(
        r#"{"definition": "core", "changes": [{"repository": "https://example.invalid/x", "pull": 1}]}"#
            .to_string(),
    );
    assert_eq!(status, 400, "{reply:?}");

    // A run: its members at their commits, and a job for each platform.
    let (status, run) = start(both.clone());
    assert_eq!(status, 201, "{run:?}");
    let id = run.get("id").unwrap().as_i64().unwrap();
    assert_eq!(str_of(&run, "state"), "running");
    // A run's members, by the refs they are read from.
    let members_of = |run: &Value| -> BTreeMap<String, Value> {
        run.get("members")
            .unwrap()
            .as_array()
            .unwrap()
            .iter()
            .map(|member| (str_of(member, "ref").to_string(), member.clone()))
            .collect()
    };
    let members = members_of(&run);
    assert_eq!(members.len(), 2);
    let pull = &members["refs/pull/7/head"];
    assert_eq!(pull.get("pull").unwrap().as_i64(), Some(7));
    assert_eq!(str_of(pull, "repository"), a);
    assert_eq!(str_of(pull, "commit"), commit("a"));
    assert_eq!(str_of(&members["refs/heads/fix"], "commit"), commit("b"));
    assert_eq!(run.get("jobs").unwrap().as_array().unwrap().len(), 2);

    let session = c.register("pull-request", "linux", "amd64");
    let claim = || {
        let (status, reply) = c.worker("/worker/v1/claim", &session, Value::object::<&str>([]));
        assert_eq!(status, 200, "{reply:?}");
        let job = reply.get("job").unwrap();
        (!job.is_null()).then(|| {
            (
                (
                    job.get("job_id").unwrap().as_i64().unwrap(),
                    job.get("attempt").unwrap().as_i64().unwrap(),
                ),
                job.get("description").unwrap().clone(),
            )
        })
    };
    let mut jobs = Vec::new();
    for _ in 0..2 {
        let (job, description) = claim().expect("a job for each platform");
        let parameters = description.get("parameters").unwrap();
        // The job is the platform's, with the changes and the repos file.
        assert_eq!(str_of(parameters, "rosdistro"), "rolling");
        assert_eq!(parameters.get("ci_run").unwrap().as_i64(), Some(id));
        let platform = str_of(parameters, "ci_platform").to_string();
        assert_eq!(
            str_of(&description, "image"),
            format!("registry.example/{platform}")
        );
        assert_eq!(
            parameters.get("changes").unwrap().to_json(),
            format!(
                r#"[{{"url":"{a}","ref":"refs/pull/7/head","commit":"{}"}},{{"url":"{b}","ref":"refs/heads/fix","commit":"{}"}}]"#,
                commit("a"),
                commit("b")
            )
        );
        let input = &description.get("inputs").unwrap().as_array().unwrap()[0];
        assert_eq!(str_of(input, "name"), "workspace.repos");
        assert_eq!(
            str_of(input, "url"),
            "https://files.example.invalid/core.repos"
        );
        jobs.push((platform, job));
    }
    assert!(claim().is_none());
    jobs.sort();
    assert_eq!(jobs[0].0, "rhel");
    let state_of = |id: i64| {
        let (status, run) = c.admin("GET", &format!("/admin/v1/ci/runs/{id}"), None);
        assert_eq!(status, 200, "{run:?}");
        str_of(&run, "state").to_string()
    };
    let wait_for = |id: i64, state: &str| {
        let deadline = Instant::now() + Duration::from_secs(30);
        while state_of(id) != state {
            assert!(Instant::now() < deadline, "run {id} is {}", state_of(id));
            thread::sleep(Duration::from_millis(200));
        }
    };
    // One platform passing is not the run passing.
    assert_eq!(c.finish(&session, jobs[0].1, "success", Vec::new()).0, 200);
    thread::sleep(Duration::from_secs(3));
    assert_eq!(state_of(id), "running");
    assert_eq!(
        c.finish(&session, jobs[1].1, "build_failure", Vec::new()).0,
        200
    );
    wait_for(id, "failed");

    // Run again: the pull request has been pushed to since, and the
    // new run tests it where it is now.
    a_refs.lock().unwrap()[1].0 = commit("c");
    let (status, again) = c.admin("POST", &format!("/admin/v1/ci/runs/{id}/rerun"), None);
    assert_eq!(status, 201, "{again:?}");
    let second = again.get("id").unwrap().as_i64().unwrap();
    assert_eq!(again.get("rerun_of").unwrap().as_i64(), Some(id));
    let members = members_of(&again);
    assert_eq!(str_of(&members["refs/pull/7/head"], "commit"), commit("c"));
    assert_eq!(str_of(&members["refs/heads/fix"], "commit"), commit("b"));
    for _ in 0..2 {
        let (job, _) = claim().unwrap();
        assert_eq!(c.finish(&session, job, "success", Vec::new()).0, 200);
    }
    wait_for(second, "passed");

    // The change keeps its runs, the newest first.
    let change = members["refs/pull/7/head"]
        .get("change")
        .unwrap()
        .as_i64()
        .unwrap();
    let (status, shown) = c.admin("GET", &format!("/admin/v1/ci/changes/{change}"), None);
    assert_eq!(status, 200, "{shown:?}");
    assert_eq!(str_of(&shown, "head"), commit("c"));
    let runs: Vec<i64> = shown
        .get("runs")
        .unwrap()
        .as_array()
        .unwrap()
        .iter()
        .map(|run| run.get("id").unwrap().as_i64().unwrap())
        .collect();
    assert_eq!(runs, [second, id]);

    // A run that is cancelled has its jobs cancelled, and is over.
    let (_, third) = start(both.clone());
    let third = third.get("id").unwrap().as_i64().unwrap();
    let (status, cancelled) = c.admin("POST", &format!("/admin/v1/ci/runs/{third}/cancel"), None);
    assert_eq!(status, 200, "{cancelled:?}");
    assert_eq!(str_of(&cancelled, "state"), "cancelled");
    assert!(
        claim().is_none(),
        "a cancelled run's jobs are not handed out"
    );
    assert_eq!(
        c.admin("POST", &format!("/admin/v1/ci/runs/{third}/cancel"), None)
            .0,
        409
    );
    thread::sleep(Duration::from_secs(3));
    assert_eq!(state_of(third), "cancelled");

    // A submitter starts runs of the definitions and in the pools its
    // token names, and sees and acts on its own runs only.
    let lists: &[(&str, &[&str])] = &[("pools", &["pull-request"]), ("templates", &["core"])];
    let (_, one) = create_token(&c, "submitter one", "submitter", lists);
    let (_, two) = create_token(&c, "submitter two", "submitter", lists);
    let (_, other) = create_token(
        &c,
        "another pool",
        "submitter",
        &[("pools", &["ci"]), ("templates", &["core"])],
    );
    let as_one = |token: &str, method: &str, path: &str, body: Option<&str>| {
        as_token(
            &c,
            token,
            method,
            path,
            body.map(|b| ci_json::parse(b).unwrap()),
        )
    };
    let (status, reply) = as_one(&other, "POST", "/admin/v1/ci/runs", Some(&both));
    assert_eq!(status, 403, "{reply:?}");
    let (status, own) = as_one(&one, "POST", "/admin/v1/ci/runs", Some(&both));
    assert_eq!(status, 201, "{own:?}");
    let own = own.get("id").unwrap().as_i64().unwrap();
    let path = format!("/admin/v1/ci/runs/{own}");
    assert_eq!(as_one(&two, "GET", &path, None).0, 404);
    assert_eq!(as_one(&two, "POST", &format!("{path}/cancel"), None).0, 404);
    let (_, listed) = as_one(&one, "GET", "/admin/v1/ci/runs", None);
    assert_eq!(listed.get("runs").unwrap().as_array().unwrap().len(), 1);
    let (_, listed) = as_one(&two, "GET", "/admin/v1/ci/runs", None);
    assert!(listed.get("runs").unwrap().as_array().unwrap().is_empty());
    assert_eq!(as_one(&one, "POST", &format!("{path}/cancel"), None).0, 200);
    assert_eq!(as_one(&one, "PUT", "/admin/v1/ci", Some(&settings)).0, 403);
}

/// A pull request of the stand-in: its state, head, author, body, and
/// whether it is a draft.
type HubPull = (String, String, String, String, bool);

/// What a stand-in for GitHub holds: its pull requests, by repository
/// and number, and every status it was given.
#[derive(Default)]
struct Hub {
    pulls: BTreeMap<(String, i64), HubPull>,
    /// (repository path, commit, state, description, target_url)
    statuses: Vec<(String, String, String, String, String)>,
}

impl Hub {
    fn pull_json(&self, path: &str, number: i64) -> Option<String> {
        let (state, head, author, body, draft) = self.pulls.get(&(path.to_string(), number))?;
        let (state, merged) = match state.as_str() {
            "merged" => ("closed", r#""2026-12-01T00:00:00Z""#),
            other => (other, "null"),
        };
        Some(format!(
            r#"{{"number": {number}, "state": "{state}", "merged_at": {merged},
                "title": "Change {number}", "body": {}, "draft": {draft},
                "html_url": "https://hub.example.invalid/{path}/pull/{number}",
                "user": {{"login": "{author}"}}, "base": {{"ref": "rolling"}},
                "head": {{"sha": "{head}"}}}}"#,
            Value::from(body.as_str()).to_json()
        ))
    }
}

/// Serves enough of GitHub's API for the adapter: the open pull
/// requests of a repository, one pull request, and statuses. It wants
/// the token.
fn serve_hub(hub: Arc<Mutex<Hub>>) -> String {
    use std::io::{Read, Write};
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let mut request = Vec::new();
            let mut buffer = [0u8; 8192];
            let (head, body) = loop {
                let Ok(read) = stream.read(&mut buffer) else {
                    break (String::new(), Vec::new());
                };
                if read == 0 {
                    break (String::new(), Vec::new());
                }
                request.extend_from_slice(&buffer[..read]);
                let Some(end) = request.windows(4).position(|w| w == b"\r\n\r\n") else {
                    continue;
                };
                let head = String::from_utf8_lossy(&request[..end]).into_owned();
                let length = head
                    .lines()
                    .filter_map(|line| line.split_once(':'))
                    .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
                    .and_then(|(_, value)| value.trim().parse::<usize>().ok())
                    .unwrap_or(0);
                if request.len() >= end + 4 + length {
                    break (head, request[end + 4..end + 4 + length].to_vec());
                }
            };
            let mut words = head.split_whitespace();
            let (method, target) = (words.next().unwrap_or(""), words.next().unwrap_or(""));
            let authorized = head
                .lines()
                .any(|line| line.eq_ignore_ascii_case("authorization: bearer the-test-token"));
            let path = target.split('?').next().unwrap_or("");
            let parts: Vec<&str> = path.trim_start_matches('/').split('/').collect();
            let mut hub = hub.lock().unwrap();
            let (status, answer) = match (authorized, method, parts.as_slice()) {
                (false, _, _) => (401, r#"{"message": "Bad credentials"}"#.to_string()),
                (true, "GET", ["repos", owner, name, "pulls"]) => {
                    let of = format!("{owner}/{name}");
                    let listed: Vec<String> = hub
                        .pulls
                        .iter()
                        .filter(|((path, _), pull)| *path == of && pull.0 == "open")
                        .filter_map(|((path, number), _)| hub.pull_json(path, *number))
                        .collect();
                    (200, format!("[{}]", listed.join(",")))
                }
                (true, "GET", ["repos", owner, name, "pulls", number]) => {
                    match hub.pull_json(&format!("{owner}/{name}"), number.parse().unwrap_or(0)) {
                        Some(pull) => (200, pull),
                        None => (404, r#"{"message": "Not Found"}"#.to_string()),
                    }
                }
                (true, "POST", ["repos", owner, name, "statuses", commit]) => {
                    let given = ci_json::parse_bytes(&body).unwrap();
                    let word = |name: &str| {
                        given
                            .get(name)
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string()
                    };
                    assert_eq!(word("context"), "ci");
                    hub.statuses.push((
                        format!("{owner}/{name}"),
                        commit.to_string(),
                        word("state"),
                        word("description"),
                        word("target_url"),
                    ));
                    (201, "{}".to_string())
                }
                _ => (404, r#"{"message": "Not Found"}"#.to_string()),
            };
            let _ = stream.write_all(
                format!(
                    "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{answer}",
                    answer.len()
                )
                .as_bytes(),
            );
        }
    });
    format!("http://{address}")
}

/// CI through a forge adapter: a pull request is run when it is opened
/// or pushed to, linked pull requests of one author are run together
/// and reported on together, a stranger's link is one-way, and what
/// cannot be run says why on the pull request.
#[test]
fn pull_requests_are_run_by_themselves_and_linked_ones_together() {
    use std::os::unix::fs::PermissionsExt;
    let Some(c) = Coordinator::start(&["--reconcile-interval-seconds", "1"]) else {
        return;
    };
    let hub = Arc::new(Mutex::new(Hub::default()));
    let web = serve_hub(Arc::clone(&hub));
    let token_file = c.data_dir.join("forge-token");
    fs::write(&token_file, "the-test-token\n").unwrap();
    fs::set_permissions(&token_file, fs::Permissions::from_mode(0o600)).unwrap();
    let commit = |digits: &str| digits.repeat(40 / digits.len());
    let settings = |repositories: &str| {
        ci_json::parse(&format!(
            r#"{{"settle_seconds": 2, "site_url": "https://site.example.invalid/ci/",
                "forges": [{{"kind": "github", "web": "{web}", "api": "{web}",
                             "token_file": "{}", "poll_seconds": 1}}],
                "definitions": [{{"name": "core", "automatic": true, "base_branches": ["rolling"],
                  "repos_file": "https://files.example.invalid/core.repos",
                  "repositories": [{repositories}],
                  "platforms": [{{"name": "ubuntu", "pool": "pull-request", "os": "linux",
                    "arch": "amd64", "job": {{"image": "registry.example/image@sha256:0123",
                                             "command": ["true"], "timeout_seconds": 60}}}}]}}]}}"#,
            token_file.display()
        ))
        .unwrap()
    };
    // An automatic definition's repositories are of a forge that is named.
    let (status, reply) = c.admin(
        "PUT",
        "/admin/v1/ci",
        Some(settings(r#""https://elsewhere.example.invalid/o/a""#)),
    );
    assert_eq!(status, 400, "{reply:?}");
    let (status, reply) = c.admin(
        "PUT",
        "/admin/v1/ci",
        Some(settings(&format!(
            r#""{web}/o/a", "{web}/o/b", "{web}/o/c""#
        ))),
    );
    assert_eq!(status, 200, "{reply:?}");

    let open = |path: &str, number: i64, head: &str, author: &str, body: &str, draft: bool| {
        hub.lock().unwrap().pulls.insert(
            (path.to_string(), number),
            (
                "open".to_string(),
                commit(head),
                author.to_string(),
                body.to_string(),
                draft,
            ),
        );
    };
    // The runs, the oldest first, each as its state, the members it
    // tests and the members it reports on.
    let runs = || -> Vec<(i64, String, Vec<String>, Vec<String>)> {
        let (_, listed) = c.admin("GET", "/admin/v1/ci/runs", None);
        let mut runs: Vec<_> = listed
            .get("runs")
            .unwrap()
            .as_array()
            .unwrap()
            .iter()
            .map(|run| {
                let members = run.get("members").unwrap().as_array().unwrap();
                let name = |member: &Value| {
                    format!(
                        "{}#{}@{}",
                        str_of(member, "repository").rsplit('/').next().unwrap(),
                        member.get("pull").unwrap().as_i64().unwrap(),
                        &str_of(member, "commit")[..2]
                    )
                };
                (
                    run.get("id").unwrap().as_i64().unwrap(),
                    str_of(run, "state").to_string(),
                    members.iter().map(name).collect(),
                    members
                        .iter()
                        .filter(|m| m.get("reports").unwrap().as_bool() == Some(true))
                        .map(name)
                        .collect(),
                )
            })
            .collect();
        runs.sort();
        runs
    };
    let wait_for_runs = |count: usize| {
        let deadline = Instant::now() + Duration::from_secs(40);
        while runs().len() < count {
            assert!(Instant::now() < deadline, "the runs are {:?}", runs());
            thread::sleep(Duration::from_millis(300));
        }
        runs()
    };
    // The statuses a commit was given, in order.
    let statuses = |path: &str, head: &str| -> Vec<(String, String)> {
        hub.lock()
            .unwrap()
            .statuses
            .iter()
            .filter(|(of, at, ..)| of == path && *at == commit(head))
            .map(|(_, _, state, description, _)| (state.clone(), description.clone()))
            .collect()
    };
    let wait_for_status = |path: &str, head: &str, state: &str| {
        let deadline = Instant::now() + Duration::from_secs(40);
        while statuses(path, head).last().map(|s| s.0.as_str()) != Some(state) {
            assert!(
                Instant::now() < deadline,
                "{path} {head}: {:?}",
                statuses(path, head)
            );
            thread::sleep(Duration::from_millis(300));
        }
        statuses(path, head).last().unwrap().1.clone()
    };

    // A pull request is run a while after it is opened, and says so.
    open("o/a", 1, "a1", "ann", "A change.", false);
    let listed = wait_for_runs(1);
    let names = |list: &[&str]| list.iter().map(|s| s.to_string()).collect::<Vec<_>>();
    assert_eq!(listed[0].2, names(&["a#1@a1"]));
    assert_eq!(listed[0].3, names(&["a#1@a1"]));
    assert_eq!(wait_for_status("o/a", "a1", "pending"), "Run 1 is going");
    // It said so from the moment it was found, before the run started.
    assert_eq!(
        statuses("o/a", "a1"),
        [
            (
                "pending".to_string(),
                "Waiting: a run starts once nothing has changed for 2 seconds".to_string()
            ),
            ("pending".to_string(), "Run 1 is going".to_string()),
        ]
    );
    assert_eq!(
        hub.lock().unwrap().statuses[1].4,
        "https://site.example.invalid/ci/run.html?id=1"
    );

    // A second by the same author that names the first: the two are one
    // group. The run of the first alone is out of date and is cancelled,
    // and the new one tests both and is reported on both.
    open(
        "o/b",
        2,
        "b1",
        "ann",
        "Needs the other.\n\nDepends-On: o/a#1\n",
        false,
    );
    let listed = wait_for_runs(2);
    assert_eq!(listed[0].1, "cancelled");
    assert!(listed[0].3.is_empty(), "the old run says no more");
    assert_eq!(listed[1].2, names(&["a#1@a1", "b#2@b1"]));
    assert_eq!(listed[1].3, names(&["a#1@a1", "b#2@b1"]));
    wait_for_status("o/b", "b1", "pending");
    assert_eq!(wait_for_status("o/a", "a1", "pending"), "Run 2 is going");

    let session = c.register("pull-request", "linux", "amd64");
    let finish_next = |outcome: &str| {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            if let Some(job) = c.claim(&session) {
                assert_eq!(c.finish(&session, job, outcome, Vec::new()).0, 200);
                return;
            }
            assert!(Instant::now() < deadline, "no job was queued");
            thread::sleep(Duration::from_millis(200));
        }
    };
    finish_next("success");
    assert_eq!(
        wait_for_status("o/a", "a1", "success"),
        "Run 2 passed on every platform"
    );
    wait_for_status("o/b", "b1", "success");

    // Going back to the first to name the second changes nothing: the
    // group already had that link.
    open(
        "o/a",
        1,
        "a1",
        "ann",
        "A change.\n\nDepends-On: o/b#2",
        false,
    );
    thread::sleep(Duration::from_secs(6));
    assert_eq!(runs().len(), 2);

    // A push to one member runs the group at its new commits.
    open(
        "o/b",
        2,
        "b2",
        "ann",
        "Needs the other.\n\nDepends-On: o/a#1\n",
        false,
    );
    let listed = wait_for_runs(3);
    assert_eq!(listed[2].2, names(&["a#1@a1", "b#2@b2"]));
    finish_next("build_failure");
    assert_eq!(wait_for_status("o/b", "b2", "failure"), "Run 3 failed");
    assert_eq!(wait_for_status("o/a", "a1", "failure"), "Run 3 failed");

    // A stranger's pull request that names one of them is tested with
    // the group, and its result is its own: the group is left alone.
    open("o/c", 3, "c1", "bob", "Depends-On: o/b#2", false);
    let listed = wait_for_runs(4);
    assert_eq!(listed[3].2, names(&["a#1@a1", "b#2@b2", "c#3@c1"]));
    assert_eq!(listed[3].3, names(&["c#3@c1"]));
    finish_next("success");
    wait_for_status("o/c", "c1", "success");
    assert_eq!(statuses("o/a", "a1").last().unwrap().0, "failure");

    // A draft is not run until it is ready.
    hub.lock().unwrap().pulls.remove(&("o/c".to_string(), 3));
    open("o/c", 4, "d1", "cat", "Not yet.", true);
    thread::sleep(Duration::from_secs(6));
    assert_eq!(runs().len(), 4);
    open("o/c", 4, "d1", "cat", "Not yet.", false);
    let listed = wait_for_runs(5);
    assert_eq!(listed[4].2, names(&["c#4@d1"]));
    finish_next("success");
    wait_for_status("o/c", "d1", "success");

    // A member that is closed without being merged stops the runs of
    // what names it, and the pull request says why.
    hub.lock()
        .unwrap()
        .pulls
        .get_mut(&("o/b".to_string(), 2))
        .unwrap()
        .0 = "closed".to_string();
    assert_eq!(
        wait_for_status("o/a", "a1", "error"),
        "Not run: it names o/b#2, which was closed without being merged"
    );
    assert_eq!(runs().len(), 5);
    // With the link gone it is run again, alone.
    open("o/a", 1, "a1", "ann", "A change.", false);
    let listed = wait_for_runs(6);
    assert_eq!(listed[5].2, names(&["a#1@a1"]));
    finish_next("success");
    assert_eq!(
        wait_for_status("o/a", "a1", "success"),
        "Run 6 passed on every platform"
    );

    // A line that names nothing readable stops the run, and says so.
    open("o/a", 1, "a2", "ann", "Depends-On: somewhere else", false);
    assert_eq!(
        wait_for_status("o/a", "a2", "error"),
        "Not run: the line \"Depends-On: somewhere else\" names nothing that can be read"
    );
    assert_eq!(runs().len(), 6);

    // A token file that others can read is not used, and the trouble is
    // shown with the repository.
    fs::set_permissions(&token_file, fs::Permissions::from_mode(0o644)).unwrap();
    open("o/a", 1, "a3", "ann", "A change.", false);
    thread::sleep(Duration::from_secs(5));
    assert_eq!(
        runs().len(),
        6,
        "nothing is read with a token others can read"
    );
}

/// Several repositories are served under one name, each for one release
/// of an operating system, as the repositories of the existing build
/// farm are: an apt one for each suite, an RPM one in a directory for
/// each version.
#[test]
fn the_releases_of_an_operating_system_are_served_under_one_name() {
    let key_path = std::env::temp_dir().join(format!("ros2ci-test-key-rel-{}", std::process::id()));
    let key =
        ci_openpgp::SigningKey::generate("Test <test@example.invalid>", 1_795_000_000).unwrap();
    fs::write(&key_path, key.to_file_text()).unwrap();
    let repo_url = format!("http://127.0.0.1:{}", free_port());
    let Some(c) = Coordinator::start(&[
        "--signing-key",
        key_path.to_str().unwrap(),
        "--repo-listen",
        repo_url.strip_prefix("http://").unwrap(),
    ]) else {
        return;
    };
    let fetch = |path: &str| c.call(&repo_url, "GET", path, None, None);
    let create = |text: &str| {
        c.admin(
            "POST",
            "/admin/v1/repositories",
            Some(ci_json::parse(text).unwrap()),
        )
    };
    let apt = |name: &str, suite: &str, suffix: &str| {
        format!(
            r#"{{"name": "{name}", "format": "apt", "suite": "{suite}", "version_suffix": "{suffix}",
                "architectures": ["amd64"], "source_arch": "amd64", "served_as": "ubuntu"}}"#
        )
    };
    let rpm = |name: &str, release: &str| {
        format!(
            r#"{{"name": "{name}", "format": "rpm", "version_suffix": ".el{release}",
                "architectures": ["amd64"], "source_arch": "amd64", "served_as": "rhel",
                "release": "{release}"}}"#
        )
    };
    assert_eq!(
        create(&apt("ubuntu-resolute", "resolute", "resolute")).0,
        201
    );
    assert_eq!(create(&apt("ubuntu-noble", "noble", "noble")).0, 201);
    // One suite, and one version suffix, once under a name: the files
    // of the suites are in one pool.
    let (status, reply) = create(&apt("ubuntu-again", "noble", "other"));
    assert_eq!(status, 409, "{reply:?}");
    assert_eq!(
        str_of(&reply, "error"),
        "ubuntu-noble, which is served as ubuntu already, has the suite noble"
    );
    let (status, reply) = create(&apt("ubuntu-again", "jammy", "noble"));
    assert_eq!(status, 409, "{reply:?}");
    // What is served under a name is of one format.
    let (status, reply) =
        create(&rpm("rhel-10", "10").replace(r#""served_as": "rhel""#, r#""served_as": "ubuntu""#));
    assert_eq!(status, 409, "{reply:?}");
    assert_eq!(create(&rpm("rhel-10", "10")).0, 201);
    assert_eq!(create(&rpm("rhel-9", "9")).0, 201);
    let (status, reply) = create(&rpm("rhel-again", "9"));
    assert_eq!(status, 409, "{reply:?}");
    // An RPM repository that shares its name has a directory of its own.
    let (status, reply) = create(&rpm("rhel-plain", "").replace(r#", "release": """#, ""));
    assert_eq!(status, 409, "{reply:?}");
    let (status, reply) = create(&rpm("rhel-bad", "testing"));
    assert_eq!(status, 400, "{reply:?}");

    // Each is a signed repository at once, where a client of the
    // existing farm would look for it, and nowhere under its own name.
    for stage in ["building", "testing", "main"] {
        for suite in ["resolute", "noble"] {
            let (status, release) = fetch(&format!("/ubuntu/{stage}/dists/{suite}/Release"));
            assert_eq!(status, 200, "{stage} {suite}");
            let release = String::from_utf8(release).unwrap();
            assert!(release.contains(&format!("Origin: ubuntu\nLabel: ubuntu\nSuite: {suite}\n")));
        }
        for release in ["9", "10"] {
            let path = format!("/rhel/{stage}/{release}/x86_64/repodata/repomd.xml");
            assert_eq!(fetch(&path).0, 200, "{path}");
            assert_eq!(fetch(&format!("/rhel/{stage}/{release}/key.asc")).0, 200);
        }
        assert_eq!(
            fetch(&format!("/rhel/{stage}/x86_64/repodata/repomd.xml")).0,
            404
        );
        assert_eq!(
            fetch(&format!("/ubuntu-noble/{stage}/dists/noble/Release")).0,
            404
        );
    }
    let (_, status) = c.admin("GET", "/admin/v1/repositories/rhel-9", None);
    assert_eq!(str_of(&status, "served_as"), "rhel");
    assert_eq!(str_of(&status, "release"), "9");

    // A build published for one release is listed in that release's
    // index alone, and its file is in the pool they share.
    let session = c.register("release", "linux", "amd64");
    let build = |repository: &str, suffix: &str| {
        let (status, reply) = c.admin(
            "POST",
            &format!("/admin/v1/repositories/{repository}/revisions"),
            Some(Value::object([
                ("package", Value::from("my_tool")),
                ("version", Value::from("1.2.3")),
            ])),
        );
        assert_eq!(status, 200, "{reply:?}");
        let metadata = format!(
            r#"{{"version": 1, "format": "deb", "packages": [{{"file": "packages/my-tool.deb",
                "kind": "binary", "fields": [["Package", "ros-rolling-my-tool"],
                ["Version", "1.2.3-1{suffix}"], ["Architecture", "amd64"]]}}]}}"#
        );
        let job_id = c.submit("release", "linux", "amd64");
        let job = c.claim(&session).unwrap();
        let mut listed = Vec::new();
        for (path, data) in [
            ("packages/my-tool.deb", suffix.as_bytes()),
            ("repo-metadata.json", metadata.as_bytes()),
        ] {
            let target = format!("/worker/v1/jobs/{job_id}/attempts/1/artifacts/{path}");
            assert_eq!(
                c.call(&c.worker_url, "PUT", &target, Some(&session), Some(data))
                    .0,
                200
            );
            listed.push(Value::object([
                ("path", Value::from(path)),
                ("size", Value::Int(data.len() as i64)),
                ("sha256", Value::from(hex_encode(&sha256(data)))),
            ]));
        }
        assert_eq!(c.finish(&session, job, "success", listed).0, 200);
        let (status, reply) = c.admin(
            "POST",
            &format!("/admin/v1/repositories/{repository}/publish"),
            Some(Value::object([
                ("job_id", Value::Int(job_id)),
                ("package", Value::from("my_tool")),
                ("version", Value::from("1.2.3")),
                ("revision", Value::Int(1)),
                ("names", Value::strings(["ros-rolling-my-tool"])),
            ])),
        );
        assert_eq!(status, 200, "{reply:?}");
    };
    build("ubuntu-noble", "noble");
    let listed = |suite: &str| {
        let path = format!("/ubuntu/building/dists/{suite}/main/binary-amd64/Packages");
        String::from_utf8(fetch(&path).1).unwrap()
    };
    assert!(listed("noble").contains("Version: 1.2.3-1noble\n"));
    assert_eq!(listed("resolute"), "");
    build("ubuntu-resolute", "resolute");
    assert!(listed("resolute").contains("Version: 1.2.3-1resolute\n"));
    assert!(!listed("noble").contains("resolute"));
    for suffix in ["noble", "resolute"] {
        let (status, file) = fetch(&format!(
            "/ubuntu/building/pool/amd64/my_tool/1.2.3-1{suffix}/my-tool.deb"
        ));
        assert_eq!(status, 200);
        assert_eq!(file, suffix.as_bytes());
    }
    let _ = fs::remove_file(&key_path);
}

/// Two distributions beside each other: each has its own rosdistro, its
/// own intakes, its own target and its own repository, and nothing that
/// is done to one touches the other.
#[test]
fn two_distributions_are_built_side_by_side() {
    let key_path = std::env::temp_dir().join(format!("ros2ci-test-key-2d-{}", std::process::id()));
    let key =
        ci_openpgp::SigningKey::generate("Test <test@example.invalid>", 1_795_000_000).unwrap();
    fs::write(&key_path, key.to_file_text()).unwrap();
    let repo_url = format!("http://127.0.0.1:{}", free_port());
    let store = Store::start();
    let Some(c) = Coordinator::start(&[
        "--signing-key",
        key_path.to_str().unwrap(),
        "--reconcile-interval-seconds",
        "1",
        "--repo-listen",
        repo_url.strip_prefix("http://").unwrap(),
        "--publish-url",
        &store.url,
        "--publish-interval-seconds",
        "1",
    ]) else {
        return;
    };
    // One repository for the platform, which both distributions and the
    // tools are published into.
    {
        let (status, reply) = c.admin(
            "POST",
            "/admin/v1/repositories",
            Some(Value::object([
                ("name", Value::from("shared-apt")),
                ("format", Value::from("apt")),
                ("suite", Value::from("resolute")),
                ("version_suffix", Value::from("resolute")),
                ("architectures", Value::strings(["amd64"])),
                ("source_arch", Value::from("amd64")),
            ])),
        );
        assert_eq!(status, 201, "{reply:?}");
    }
    let rolling_git = serve_git_refs("c0ffee0000000000000000000000000000000001");
    let jazzy_git = serve_git_refs("c0ffee0000000000000000000000000000000002");
    // The settings of a distribution, with one target.
    let config = |rosdistro: &str, git: &str, target: &str, repository: &str| {
        let text = format!(
            r#"{{"rosdistro": "{rosdistro}", "rosdistro_repository": "{git}",
                "rosdistro_branch": "main",
                "rosdistro_files": "https://files.example.invalid/{rosdistro}", "poll_seconds": 3600,
                "build_retries": 0, "retry_backoff_seconds": 1,
                "check": {{"pool": "release", "os": "linux", "arch": "amd64",
                    "job": {{"image": "registry.example/check", "command": ["run"], "timeout_seconds": 60}}}},
                "archive": {{"pool": "release", "os": "linux", "arch": "amd64",
                    "job": {{"image": "registry.example/archive", "command": ["run"], "timeout_seconds": 60}}}},
                "targets": [{{"name": "{target}", "repository": "{repository}",
                              "repository_url": "http://repo.example.invalid/{repository}",
                              "platform": {{"os": "ubuntu", "version": "resolute"}},
                              "names": ["ros-{rosdistro}-{{name}}"], "docs": true,
                              "pool": "release", "os": "linux", "arch": "amd64",
                              "job": {{"image": "registry.example/build", "command": ["run"],
                                       "timeout_seconds": 60}}}}]}}"#
        );
        ci_json::parse(&text).unwrap()
    };
    let configure = |config: Value| c.admin("PUT", "/admin/v1/reconciler", Some(config));
    let (status, reply) = configure(config(
        "rolling",
        &rolling_git,
        "rolling-ubuntu",
        "shared-apt",
    ));
    assert_eq!(status, 200, "{reply:?}");
    // A target belongs to one distribution. A repository is shared: the
    // two distributions each have a package named "pkg" in it.
    let (status, reply) = configure(config("jazzy", &jazzy_git, "rolling-ubuntu", "shared-apt"));
    assert_eq!(status, 400, "{reply:?}");
    assert_eq!(
        str_of(&reply, "error"),
        "rolling has a target named rolling-ubuntu already"
    );
    let (status, reply) = configure(config("jazzy", &jazzy_git, "jazzy-ubuntu", "shared-apt"));
    assert_eq!(status, 200, "{reply:?}");

    // The test is the worker, and the one worker of both distributions.
    let session = c.register("release", "linux", "amd64");
    let claim = || {
        let (status, reply) = c.worker("/worker/v1/claim", &session, Value::object::<&str>([]));
        assert_eq!(status, 200, "{reply:?}");
        let job = reply.get("job").unwrap();
        (!job.is_null()).then(|| {
            (
                (
                    job.get("job_id").unwrap().as_i64().unwrap(),
                    job.get("attempt").unwrap().as_i64().unwrap(),
                ),
                job.get("description")
                    .unwrap()
                    .get("parameters")
                    .unwrap()
                    .clone(),
            )
        })
    };
    let finish_with = |job: (i64, i64), files: &[(&str, &[u8])]| {
        let mut listed = Vec::new();
        for (path, data) in files {
            let target = format!(
                "/worker/v1/jobs/{}/attempts/{}/artifacts/{path}",
                job.0, job.1
            );
            assert_eq!(
                c.call(&c.worker_url, "PUT", &target, Some(&session), Some(data))
                    .0,
                200
            );
            listed.push(Value::object([
                ("path", Value::from(*path)),
                ("size", Value::Int(data.len() as i64)),
                ("sha256", Value::from(hex_encode(&sha256(data)))),
            ]));
        }
        assert_eq!(c.finish(&session, job, "success", listed).0, 200);
    };
    // The version each distribution's rosdistro releases of the one
    // repository there is.
    let released: RefCell<BTreeMap<String, String>> = RefCell::new(BTreeMap::from([
        ("rolling".to_string(), "1.0.0".to_string()),
        ("jazzy".to_string(), "2.0.0".to_string()),
    ]));
    let archived: RefCell<BTreeSet<(String, String)>> = RefCell::new(BTreeSet::new());
    let tarball = |rosdistro: &str, version: &str| format!("{rosdistro} source {version}");
    let packages = |version: &str| {
        format!(
            r#"[{{"name": "pkg", "path": "pkg", "version": "{version}", "build_type": "ament_cmake",
                  "depends": [], "test_depends": [], "groups": []}}]"#
        )
    };
    // A tools check that finds no tools, and the distribution whose
    // rosdistro a tools check reads.
    const NO_TOOLS: &str = r#"{"status": "success", "tools": [], "binaries": [], "problems": [], "moved_tool_tags": []}"#;
    let tools_of = |parameters: &Value| {
        let url = str_of(parameters, "rosdistro_url");
        let rest = url.strip_prefix("https://files.example.invalid/").unwrap();
        rest.split('/').next().unwrap().to_string()
    };
    // Does every job there is, as a worker would, and returns what the
    // jobs were: the kind, the distribution, and for a build its target
    // and rebuild counter. It stops when nothing has come for a while.
    let work = || {
        let mut did = Vec::new();
        let mut idle_since = Instant::now();
        while idle_since.elapsed() < Duration::from_secs(4) {
            let Some((job, parameters)) = claim() else {
                thread::sleep(Duration::from_millis(200));
                continue;
            };
            let rosdistro = parameters
                .get("rosdistro")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let version = released
                .borrow()
                .get(&rosdistro)
                .cloned()
                .unwrap_or_default();
            match parameters.get("job").and_then(Value::as_str) {
                Some("release_check") => {
                    assert_eq!(
                        str_of(&parameters, "rosdistro_url"),
                        format!(
                            "https://files.example.invalid/{rosdistro}/c0ffee000000000000000000000000000000000{}",
                            if rosdistro == "rolling" { 1 } else { 2 }
                        )
                    );
                    // The check is told only this distribution's releases.
                    for known in parameters.get("archived").unwrap().as_array().unwrap() {
                        assert!(archived
                            .borrow()
                            .contains(&(rosdistro.clone(), str_of(known, "version").to_string())));
                    }
                    let state = match archived
                        .borrow()
                        .contains(&(rosdistro.clone(), version.clone()))
                    {
                        true => "archived",
                        false => "new",
                    };
                    let results = format!(
                        r#"{{"status": "success", "problems": [], "moved_tags": [], "releases": [
                             {{"repository": "repo", "url": "https://example.invalid/repo.git",
                               "version": "{version}", "tag": "{version}", "commit": "{}",
                               "state": "{state}", "skipped": [], "docs": {}, "packages": {}}}]}}"#,
                        "5".repeat(40),
                        // Jazzy's release says it has no documentation.
                        rosdistro != "jazzy",
                        packages(&version)
                    );
                    finish_with(job, &[("results.json", results.as_bytes())]);
                    did.push(format!("check {rosdistro}"));
                }
                Some("source_archive") => {
                    let source = tarball(&rosdistro, &version);
                    let record = format!(
                        r#"{{"repository": "repo", "url": "https://example.invalid/repo.git",
                            "version": "{version}", "tag": "{version}", "commit": "{}",
                            "sha256": "{}", "skipped": [], "packages": {}}}"#,
                        "5".repeat(40),
                        hex_encode(&sha256(source.as_bytes())),
                        packages(&version)
                    );
                    finish_with(
                        job,
                        &[
                            ("source.tar.gz", source.as_bytes()),
                            ("record.json", record.as_bytes()),
                        ],
                    );
                    archived.borrow_mut().insert((rosdistro.clone(), version));
                    did.push(format!("archive {rosdistro}"));
                }
                Some("tools_check") => {
                    finish_with(job, &[("results.json", NO_TOOLS.as_bytes())]);
                    did.push(format!("tools {}", tools_of(&parameters)));
                }
                _ => {
                    assert_eq!(str_of(&parameters, "package"), "pkg");
                    let target = str_of(&parameters, "target");
                    assert_eq!(target, format!("{rosdistro}-ubuntu"));
                    // The pages of a package are built unless its
                    // release says it has none to build.
                    assert_eq!(
                        parameters.get("docs").and_then(Value::as_bool),
                        (rosdistro != "jazzy").then_some(true),
                        "{rosdistro}"
                    );
                    let revision = parameters.get("revision").unwrap().as_i64().unwrap();
                    let metadata = format!(
                        r#"{{"version": 1, "format": "deb", "packages": [{{"file": "packages/p.deb",
                            "kind": "binary", "fields": [["Package", "ros-{rosdistro}-pkg"],
                            ["Version", "{version}-{revision}resolute"], ["Architecture", "amd64"]]}}]}}"#
                    );
                    finish_with(
                        job,
                        &[
                            ("packages/p.deb", tarball(&rosdistro, &version).as_bytes()),
                            ("repo-metadata.json", metadata.as_bytes()),
                        ],
                    );
                    did.push(format!("build {target} {revision}"));
                }
            }
            idle_since = Instant::now();
        }
        did.sort();
        did
    };
    // What a stage of the repository lists of one distribution's
    // packages, as a client reads its index.
    let stage = |rosdistro: &str, stage: &str| -> Vec<String> {
        let (status, index) = c.call(
            &repo_url,
            "GET",
            &format!("/shared-apt/{stage}/dists/resolute/main/binary-amd64/Packages"),
            None,
            None,
        );
        assert_eq!(status, 200);
        let index = String::from_utf8(index).unwrap();
        let names = index.lines().filter_map(|l| l.strip_prefix("Package: "));
        let versions = index.lines().filter_map(|l| l.strip_prefix("Version: "));
        names
            .zip(versions)
            .filter(|(name, _)| name.starts_with(&format!("ros-{rosdistro}-")))
            .map(|(name, version)| format!("{name} {version}"))
            .collect()
    };
    let wait_for_stage = |repository: &str, name: &str, wanted: &[&str]| {
        let deadline = Instant::now() + Duration::from_secs(60);
        while stage(repository, name) != wanted {
            assert!(
                Instant::now() < deadline,
                "{name} of {repository} lists {:?}",
                stage(repository, name)
            );
            thread::sleep(Duration::from_millis(200));
        }
    };
    // Each distribution of the status, by its name.
    let distributions = || -> BTreeMap<String, Value> {
        let (status, reply) = c.admin("GET", "/admin/v1/reconciler", None);
        assert_eq!(status, 200, "{reply:?}");
        reply
            .get("distributions")
            .unwrap()
            .as_array()
            .unwrap()
            .iter()
            .map(|d| (str_of(d, "rosdistro").to_string(), d.clone()))
            .collect()
    };
    let target_of = |rosdistro: &str| {
        let distribution = distributions().remove(rosdistro).unwrap();
        let targets = distribution.get("targets").unwrap().as_array().unwrap();
        assert_eq!(targets.len(), 1);
        targets[0].clone()
    };
    // The one package of a distribution: its state, version, rebuild
    // counter and job.
    let package_of = |rosdistro: &str| {
        let target = target_of(rosdistro);
        let package = &target.get("packages").unwrap().as_array().unwrap()[0];
        format!(
            "{} {}-{} job {}",
            str_of(package, "state"),
            str_of(package, "version"),
            package.get("revision").unwrap().as_i64().unwrap(),
            package.get("job_id").unwrap().as_i64().unwrap()
        )
    };

    // Each distribution takes its own rosdistro in and builds its own
    // release into its own repository.
    assert_eq!(
        work(),
        [
            "archive jazzy",
            "archive rolling",
            "build jazzy-ubuntu 1",
            "build rolling-ubuntu 1",
            "check jazzy",
            "check rolling"
        ]
    );
    wait_for_stage("rolling", "testing", &["ros-rolling-pkg 1.0.0-1resolute"]);
    wait_for_stage("jazzy", "testing", &["ros-jazzy-pkg 2.0.0-1resolute"]);
    assert_eq!(
        stage("rolling", "building"),
        ["ros-rolling-pkg 1.0.0-1resolute"]
    );
    assert_eq!(
        stage("jazzy", "building"),
        ["ros-jazzy-pkg 2.0.0-1resolute"]
    );
    let status = distributions();
    assert_eq!(status.keys().collect::<Vec<_>>(), ["jazzy", "rolling"]);
    assert_eq!(
        str_of(&status["rolling"], "built_from_commit"),
        "c0ffee0000000000000000000000000000000001"
    );
    assert_eq!(
        str_of(&status["jazzy"], "built_from_commit"),
        "c0ffee0000000000000000000000000000000002"
    );
    let jazzy_before = package_of("jazzy");
    assert!(jazzy_before.starts_with("up_to_date 2.0.0-1 job "));

    // A release in one distribution queues no build in the other.
    released
        .borrow_mut()
        .insert("rolling".to_string(), "1.1.0".to_string());
    let intake = |body: Value| c.admin("POST", "/admin/v1/reconciler/intake", Some(body));
    let (status, reply) = intake(Value::object([("rosdistro", Value::from("humble"))]));
    assert_eq!(status, 404, "{reply:?}");
    let (status, reply) = intake(Value::object([("rosdistro", Value::from("rolling"))]));
    assert_eq!(status, 200, "{reply:?}");
    assert_eq!(
        work(),
        ["archive rolling", "build rolling-ubuntu 1", "check rolling"]
    );
    wait_for_stage("rolling", "testing", &["ros-rolling-pkg 1.1.0-1resolute"]);
    assert_eq!(package_of("jazzy"), jazzy_before);
    assert_eq!(stage("jazzy", "testing"), ["ros-jazzy-pkg 2.0.0-1resolute"]);

    // A rebuild says which distribution, or names a target, which
    // belongs to one.
    let rebuild = |body: Vec<(&str, Value)>| {
        let mut members = vec![("package", Value::from("pkg"))];
        members.extend(body);
        c.admin(
            "POST",
            "/admin/v1/reconciler/rebuild",
            Some(Value::object(members)),
        )
    };
    let (status, reply) = rebuild(vec![]);
    assert_eq!(status, 400, "{reply:?}");
    assert_eq!(
        str_of(&reply, "error"),
        "\"rosdistro\" must say which distribution: jazzy, rolling"
    );
    let (status, reply) = rebuild(vec![
        ("rosdistro", Value::from("jazzy")),
        ("target", Value::from("rolling-ubuntu")),
    ]);
    assert_eq!(status, 404, "{reply:?}");
    let rolling_before = package_of("rolling");
    let (status, reply) = rebuild(vec![("rosdistro", Value::from("jazzy"))]);
    assert_eq!(status, 200, "{reply:?}");
    assert_eq!(reply.get("targets").unwrap().as_i64(), Some(1));
    assert_eq!(work(), ["build jazzy-ubuntu 2"]);
    wait_for_stage("jazzy", "testing", &["ros-jazzy-pkg 2.0.0-2resolute"]);
    assert_eq!(package_of("rolling"), rolling_before);

    // Main is promoted for one distribution, which the call names.
    let promote = |body: Vec<(&str, Value)>| {
        c.admin("POST", "/admin/v1/promotions", Some(Value::object(body)))
    };
    let (status, reply) = promote(vec![]);
    assert_eq!(status, 400, "{reply:?}");
    let promote_main = |rosdistro: &str, to: Option<i64>| {
        let mut body = vec![("rosdistro", Value::from(rosdistro))];
        body.extend(to.map(|to| ("to", Value::Int(to))));
        let (status, shown) = promote(body.clone());
        assert_eq!(status, 200, "{shown:?}");
        assert_eq!(str_of(&shown, "rosdistro"), rosdistro);
        let targets = shown.get("targets").unwrap().as_array().unwrap();
        assert_eq!(targets.len(), 1);
        assert_eq!(str_of(&targets[0], "target"), format!("{rosdistro}-ubuntu"));
        body.push(("mark", Value::from(str_of(&shown, "mark"))));
        let (status, reply) = promote(body);
        assert_eq!(status, 200, "{reply:?}");
        reply.get("record").unwrap().as_i64().unwrap()
    };
    let rolling_first = promote_main("rolling", None);
    assert_eq!(
        stage("rolling", "main"),
        ["ros-rolling-pkg 1.1.0-1resolute"]
    );
    assert!(stage("jazzy", "main").is_empty());
    let jazzy_first = promote_main("jazzy", None);
    assert_eq!(stage("jazzy", "main"), ["ros-jazzy-pkg 2.0.0-2resolute"]);
    // A record is of one distribution's main.
    let (status, reply) = promote(vec![
        ("rosdistro", Value::from("jazzy")),
        ("to", Value::Int(rolling_first)),
    ]);
    assert_eq!(status, 409, "{reply:?}");
    assert_eq!(
        str_of(&reply, "error"),
        format!("record {rolling_first} is of the main of rolling, not of jazzy")
    );
    // Rolling goes on and is set back; jazzy's main stays as it is.
    let (status, reply) = rebuild(vec![("target", Value::from("rolling-ubuntu"))]);
    assert_eq!(status, 200, "{reply:?}");
    assert_eq!(work(), ["build rolling-ubuntu 2"]);
    wait_for_stage("rolling", "testing", &["ros-rolling-pkg 1.1.0-2resolute"]);
    promote_main("rolling", None);
    assert_eq!(
        stage("rolling", "main"),
        ["ros-rolling-pkg 1.1.0-2resolute"]
    );
    promote_main("rolling", Some(rolling_first));
    assert_eq!(
        stage("rolling", "main"),
        ["ros-rolling-pkg 1.1.0-1resolute"]
    );
    assert_eq!(stage("jazzy", "main"), ["ros-jazzy-pkg 2.0.0-2resolute"]);
    assert_eq!(stage("jazzy", "testing"), ["ros-jazzy-pkg 2.0.0-2resolute"]);

    let rolling_after = package_of("rolling");

    // A hold is on one target, and so on one distribution.
    let (status, reply) = c.admin(
        "POST",
        "/admin/v1/reconciler/targets/jazzy-ubuntu/hold",
        Some(Value::object([("held", Value::Bool(true))])),
    );
    assert_eq!(status, 200, "{reply:?}");
    let held = |rosdistro: &str| {
        target_of(rosdistro)
            .get("testing")
            .unwrap()
            .get("held")
            .unwrap()
            .as_bool()
            .unwrap()
    };
    assert!(held("jazzy") && !held("rolling"));

    // The site has a document for each distribution, and the overview
    // lists both, each with its own commit and its own record of main.
    let document = |name: &'static str| {
        store.wait_for("the distribution's document", move |store| {
            store
                .json(&format!("data/distributions/{name}.json"))
                .filter(|d| {
                    d.get("main").is_some_and(|main| !main.is_null())
                        && d.get("targets").unwrap().as_array().unwrap()[0]
                            .get("testing")
                            .unwrap()
                            .get("held")
                            .unwrap()
                            .as_bool()
                            == Some(name == "jazzy")
                })
        })
    };
    let jazzy = document("jazzy");
    let rolling = document("rolling");
    assert_eq!(
        jazzy.get("main").unwrap().get("record").unwrap().as_i64(),
        Some(jazzy_first)
    );
    assert_eq!(str_of(rolling.get("main").unwrap(), "kind"), "set_back");
    for (document, name, commit) in [(&jazzy, "jazzy", 2), (&rolling, "rolling", 1)] {
        assert_eq!(str_of(document, "name"), name);
        assert_eq!(
            str_of(document, "built_from_commit"),
            format!("c0ffee000000000000000000000000000000000{commit}")
        );
        let targets = document.get("targets").unwrap().as_array().unwrap();
        assert_eq!(targets.len(), 1);
        assert_eq!(str_of(&targets[0], "name"), format!("{name}-ubuntu"));
        assert_eq!(
            document.get("packages").unwrap().as_array().unwrap().len(),
            1
        );
    }
    let overview = store.json("data/overview.json").unwrap();
    let listed: Vec<&str> = overview
        .get("distributions")
        .unwrap()
        .as_array()
        .unwrap()
        .iter()
        .map(|d| str_of(d, "name"))
        .collect();
    assert_eq!(listed, ["jazzy", "rolling"]);

    // The tools are no distribution's: a distribution's settings may
    // not name places for them, and they have settings of their own,
    // with a target of their own in the same repository.
    let tools = r#"{"pool": "release", "os": "linux", "arch": "amd64",
        "job": {"image": "registry.example/tools", "command": ["run"], "timeout_seconds": 60}}"#;
    let mut members = config("rolling", &rolling_git, "rolling-ubuntu", "shared-apt")
        .as_object()
        .unwrap()
        .to_vec();
    members.push((
        "tools".to_string(),
        ci_json::parse(&format!(r#"{{"check": {tools}, "deb": {tools}}}"#)).unwrap(),
    ));
    let (status, reply) = configure(Value::Object(members));
    assert_eq!(status, 400, "{reply:?}");
    assert!(str_of(&reply, "error").starts_with("the tools are no distribution's"));
    let tools_config = ci_json::parse(&format!(
        r#"{{"kind": "tools", "rosdistro_repository": "{rolling_git}", "rosdistro_branch": "main",
            "rosdistro_files": "https://files.example.invalid/rolling", "poll_seconds": 3600,
            "tools": {{"check": {tools}, "deb": {tools}}},
            "targets": [{{"name": "tools-ubuntu", "repository": "shared-apt",
                          "repository_url": "http://repo.example.invalid/shared-apt",
                          "platform": {{"os": "ubuntu", "version": "resolute"}},
                          "pool": "release", "os": "linux", "arch": "amd64",
                          "job": {{"image": "registry.example/tools", "command": ["run"],
                                   "timeout_seconds": 60}}}}]}}"#
    ))
    .unwrap();
    let (status, reply) = configure(tools_config);
    assert_eq!(status, 200, "{reply:?}");
    // The tools are taken in by themselves, once, and no distribution
    // looks at its releases meanwhile.
    let (status, reply) = intake(Value::object([("rosdistro", Value::from("rolling"))]));
    assert_eq!(status, 200, "{reply:?}");
    let deadline = Instant::now() + Duration::from_secs(60);
    let (job, parameters) = loop {
        if let Some(claimed) = claim() {
            break claimed;
        }
        assert!(Instant::now() < deadline, "no tools check was queued");
        thread::sleep(Duration::from_millis(200));
    };
    assert_eq!(str_of(&parameters, "job"), "tools_check");
    assert_eq!(tools_of(&parameters), "rolling");
    thread::sleep(Duration::from_secs(4));
    assert!(
        claim().is_none(),
        "a distribution looked at its releases before the tools were in"
    );
    finish_with(job, &[("results.json", NO_TOOLS.as_bytes())]);
    // Then the distribution that was asked looks, and finds nothing new.
    assert_eq!(work(), ["check rolling"]);
    assert_eq!(package_of("rolling"), rolling_after);
    // The status names the tools apart from the distributions.
    let (_, status) = c.admin("GET", "/admin/v1/reconciler", None);
    assert_eq!(str_of(status.get("tools").unwrap(), "rosdistro"), "tools");
    assert_eq!(
        distributions().keys().collect::<Vec<_>>(),
        ["jazzy", "rolling"]
    );

    // A distribution's settings are removed; what it built stays.
    let remove = || c.admin("DELETE", "/admin/v1/reconciler/distributions/jazzy", None);
    assert_eq!(remove().0, 200);
    assert_eq!(remove().0, 404);
    assert_eq!(distributions().keys().collect::<Vec<_>>(), ["rolling"]);
    assert_eq!(stage("jazzy", "main"), ["ros-jazzy-pkg 2.0.0-2resolute"]);
    // With one distribution left, a call need not name it.
    let (status, reply) = promote(vec![]);
    assert_eq!(status, 200, "{reply:?}");
    assert_eq!(str_of(&reply, "rosdistro"), "rolling");
}
