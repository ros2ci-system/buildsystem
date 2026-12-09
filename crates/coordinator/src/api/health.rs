// Copyright 2026 The ros2ci authors
// SPDX-License-Identifier: Apache-2.0

//! Health: how the workers' machines, the coordinator and PostgreSQL
//! are doing.
//!
//! - A worker sends a sample of its machine with the calls it already
//!   makes. The newest is kept with the worker.
//! - The coordinator samples itself and PostgreSQL every
//!   [`Health::interval`], keeps about a day of those samples in the
//!   database, and, if it is given somewhere to send them, exports the
//!   same numbers as OTLP over HTTP, in JSON.
//! - What is wrong is worked out from those numbers when the state is
//!   published, as a list of problems in plain words.
//! - Each worker's machine gets a sample a minute for a day, and the
//!   system and each machine get a summary of each hour for 30 days.

use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use ci_http::{Body, Request};
use ci_json::Value;
use ci_net::{Connector, Url};

use super::Coordinator;
use crate::db::{Waiting, WorkerStatus};

/// A worker that never named itself and has not called for this long is
/// not shown at all: it could never be seen to come back.
const NAMELESS_FORGOTTEN: i64 = 3600;

/// What a worker said about its machine is not shown once it is this
/// old, in seconds.
const HEALTH_STALE: i64 = 180;

/// A disk this full, in percent, is a problem.
const DISK_FULL_PERCENT: u64 = 95;

/// Less memory available than this, in percent, is a problem.
const MEMORY_LOW_PERCENT: u64 = 5;

/// This share of PostgreSQL's connections in use, in percent, is a
/// problem.
const CONNECTIONS_HIGH_PERCENT: i64 = 90;

/// Jobs that have waited this long, in seconds, for a kind of worker of
/// which there is none are a problem.
const WAIT_WITHOUT_WORKER: i64 = 60;

/// How many samples are kept for the site: a day of one a minute.
const HISTORY: usize = 1440;

/// How long the samples of the workers' machines are kept, in seconds:
/// the day the site shows and an hour to spare.
const MACHINE_SAMPLES_KEPT: i64 = 25 * 3600;

/// How long the summaries of hours are kept, in seconds: 30 days.
pub const HOURS_KEPT: i64 = 30 * 24 * 3600;

/// The site not having been published for this long, in seconds, is a
/// problem.
const UNPUBLISHED: i64 = 300;

/// What each number of a sample of a machine is, before its disks.
pub const MACHINE_COLUMNS: [&str; 3] = ["load1", "cpu_percent", "memory_available_bytes"];

/// The most disks kept of what a worker says, and the longest path.
const MAX_DISKS: usize = 16;
const MAX_PATH: usize = 256;

/// What each number of a row of the history is.
const COLUMNS: [&str; 13] = [
    "at",
    "jobs_queued",
    "jobs_running",
    "workers_online",
    "workers_silent",
    "load1",
    "memory_available_bytes",
    "disk_free_bytes",
    "memory_rss_bytes",
    "database_size_bytes",
    "database_connections",
    "database_round_trip_ms",
    "jobs_waiting_to_publish",
];

pub struct Health {
    started: Instant,
    /// How often the coordinator samples itself.
    pub interval: Duration,
    /// The disks to watch: the one that holds the data directory.
    paths: Vec<PathBuf>,
    state: Mutex<State>,
    /// Jobs the publisher had yet to publish at the end of its last step.
    pub publish_waiting: AtomicI64,
    /// Where the samples are exported to, if anywhere.
    pub otlp: Option<Otlp>,
    /// When the publisher last finished a step, in seconds since 1970,
    /// and what went wrong with the last step that did not.
    pub published_at: AtomicI64,
    pub publish_error: Mutex<String>,
    /// The webhooks that cannot be reached, as the alert step found them.
    pub webhook_trouble: Mutex<Vec<Problem>>,
}

#[derive(Default)]
struct State {
    /// The newest sample, in full.
    current: Option<Value>,
    /// One row of numbers for each sample kept, oldest first.
    history: VecDeque<Value>,
    /// The summary of each hour kept, oldest first: when the hour began,
    /// then for each number its lowest, mean and highest.
    hours: VecDeque<Value>,
    /// The hour the machines were last summarized for.
    machine_hour: i64,
    loaded: bool,
}

impl Health {
    pub fn new(data_dir: PathBuf, interval: Duration, otlp: Option<Otlp>) -> Health {
        Health {
            started: Instant::now(),
            interval,
            paths: vec![data_dir],
            state: Mutex::new(State::default()),
            publish_waiting: AtomicI64::new(0),
            otlp,
            published_at: AtomicI64::new(unix_now() as i64),
            publish_error: Mutex::new(String::new()),
            webhook_trouble: Mutex::new(Vec::new()),
        }
    }
}

/// Somewhere that takes metrics as OTLP over HTTP, in JSON.
pub struct Otlp {
    connector: Connector,
    url: Url,
    authorization: Option<String>,
}

impl Otlp {
    /// `base` is the address without `/v1/metrics`, as OTLP exporters
    /// are given it.
    pub fn new(
        connector: Connector,
        base: &str,
        authorization: Option<String>,
    ) -> Result<Otlp, String> {
        let url = Url::parse(base).map_err(|e| e.to_string())?;
        if url.target.contains('?') {
            return Err("the address may not have a query".to_string());
        }
        let target = format!("{}/v1/metrics", url.target.trim_end_matches('/'));
        Ok(Otlp {
            connector,
            url: url.with_target(&target),
            authorization,
        })
    }

    fn send(&self, body: &Value) -> Result<(), String> {
        let body = body.to_json();
        let host = self.url.host_header();
        let mut request = Request::new("POST", &self.url.target, &host)
            .header("content-type", "application/json")
            .body(Body::Bytes(body.as_bytes()));
        if let Some(authorization) = &self.authorization {
            request = request.header("Authorization", authorization);
        }
        let mut response = self
            .connector
            .send(&self.url, request)
            .map_err(|e| e.to_string())?;
        let text = response.body_text(2048).unwrap_or_default();
        match response.status {
            200..=299 => Ok(()),
            status => Err(format!("answered {status}: {text}")),
        }
    }
}

pub(super) fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// A whole number that is not negative, of a member of an object.
fn whole(value: &Value, name: &str) -> Option<u64> {
    value.get(name).and_then(Value::as_u64)
}

fn real(value: &Value, name: &str) -> Option<f64> {
    value
        .get(name)
        .and_then(Value::as_f64)
        .filter(|n| n.is_finite() && *n >= 0.0)
}

/// What a worker said about its machine, with everything that is not a
/// number or a short path left out. A worker is not trusted to send
/// only what it should: this is stored and shown to everyone.
pub fn clean_worker_health(said: &Value) -> Option<Value> {
    said.as_object()?;
    let int = |name: &str| whole(said, name).map_or(Value::Null, |n| Value::Int(n as i64));
    let float = |name: &str, most: f64| {
        real(said, name)
            .filter(|n| *n <= most)
            .map_or(Value::Null, Value::Float)
    };
    let disks = said
        .get("disks")
        .and_then(Value::as_array)
        .unwrap_or(&[])
        .iter()
        .filter_map(|disk| {
            let path = disk.get("path")?.as_str()?;
            let total = whole(disk, "total_bytes")?;
            let free = whole(disk, "free_bytes")?;
            if path.is_empty() || path.len() > MAX_PATH || path.chars().any(char::is_control) {
                return None;
            }
            Some(Value::object([
                ("path", Value::from(path)),
                ("total_bytes", Value::Int(total as i64)),
                ("free_bytes", Value::Int(free.min(total) as i64)),
            ]))
        })
        .take(MAX_DISKS)
        .collect();
    Some(Value::object([
        ("cpus", int("cpus")),
        ("load1", float("load1", 1e6)),
        ("cpu_percent", float("cpu_percent", 100.0)),
        ("memory_total_bytes", int("memory_total_bytes")),
        ("memory_available_bytes", int("memory_available_bytes")),
        ("disks", Value::Array(disks)),
    ]))
}

/// A number of bytes as a person reads it.
fn bytes_text(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["bytes", "kB", "MB", "GB", "TB"];
    let mut value = bytes as f64;
    let mut unit = 0;
    while value >= 1000.0 && unit + 1 < UNITS.len() {
        value /= 1000.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{bytes} bytes")
    } else if value < 10.0 {
        format!("{value:.1} {}", UNITS[unit])
    } else {
        format!("{value:.0} {}", UNITS[unit])
    }
}

fn duration_text(seconds: i64) -> String {
    match seconds {
        s if s < 120 => format!("{s} seconds"),
        s if s < 7200 => format!("{} minutes", s / 60),
        s if s < 172_800 => format!("{} hours", s / 3600),
        s => format!("{} days", s / 86400),
    }
}

/// What is wrong with a machine, going by its sample: a disk that is
/// nearly full, or too little memory. Each comes with a short name that
/// stays the same while the numbers in the words change.
fn machine_problems(health: &Value) -> Vec<(String, String)> {
    let mut problems = Vec::new();
    for disk in health.get("disks").and_then(Value::as_array).unwrap_or(&[]) {
        let (Some(total), Some(free)) = (whole(disk, "total_bytes"), whole(disk, "free_bytes"))
        else {
            continue;
        };
        if total == 0 {
            continue;
        }
        let used = 100 - (free.min(total) as u128 * 100 / total as u128) as u64;
        if used >= DISK_FULL_PERCENT {
            let path = disk.get("path").and_then(Value::as_str).unwrap_or("?");
            problems.push((
                format!("disk:{path}"),
                format!(
                    "the disk that holds {path} is {used}% full, with {} left",
                    bytes_text(free)
                ),
            ));
        }
    }
    if let (Some(total), Some(available)) = (
        whole(health, "memory_total_bytes"),
        whole(health, "memory_available_bytes"),
    ) {
        if total > 0 && (available as u128 * 100 / total as u128) < MEMORY_LOW_PERCENT as u128 {
            problems.push((
                "memory".to_string(),
                format!(
                    "only {} of {} of memory is available",
                    bytes_text(available),
                    bytes_text(total)
                ),
            ));
        }
    }
    problems
}

/// A worker as the site shows it.
pub struct ShownWorker<'a> {
    pub worker: &'a WorkerStatus,
    /// `idle`, `running`, `draining` or `silent`.
    pub state: &'static str,
    /// What it last said about its machine, unless that is old.
    pub health: Option<Value>,
    /// What is wrong with it: a short name and plain words.
    pub problems: Vec<(String, String)>,
    /// The name its machine's history is kept under.
    pub machine: String,
}

/// Something that is wrong.
#[derive(Debug, Clone, PartialEq)]
pub struct Problem {
    /// A name that stays the same for as long as the problem stands,
    /// while the numbers in its words change.
    pub key: String,
    /// `coordinator`, `database`, `queue`, `worker`, `publisher` or
    /// `webhook`.
    pub about: String,
    pub worker_id: Option<i64>,
    pub text: String,
}

impl Problem {
    pub fn to_json(&self) -> Value {
        Value::object([
            ("id", Value::from(self.key.as_str())),
            ("about", Value::from(self.about.as_str())),
            ("worker_id", self.worker_id.map_or(Value::Null, Value::Int)),
            ("text", Value::from(self.text.as_str())),
        ])
    }
}

fn problem(key: String, about: &str, worker: Option<i64>, text: String) -> Problem {
    Problem {
        key,
        about: about.to_string(),
        worker_id: worker,
        text,
    }
}

/// The name the history of a worker's machine is kept under. It stays
/// the same when the worker starts again, and says nothing of the
/// worker's token.
pub fn machine_key(worker: &WorkerStatus) -> String {
    let name = if worker.identity.is_empty() {
        format!("{}/#{}", worker.token_id, worker.id)
    } else {
        format!("{}/{}", worker.token_id, worker.identity)
    };
    ci_crypto::hex_encode(&ci_crypto::sha256(name.as_bytes())[..8])
}

/// The lowest, the mean and the highest of some numbers, or nothing
/// when there are none. Large means are whole numbers.
fn summary(values: &[f64]) -> Value {
    if values.is_empty() {
        return Value::Null;
    }
    let number = |n: f64| {
        if n.fract() == 0.0 && n.abs() < 9e15 {
            Value::Int(n as i64)
        } else {
            Value::Float((n * 100.0).round() / 100.0)
        }
    };
    let lowest = values.iter().copied().fold(f64::INFINITY, f64::min);
    let highest = values.iter().copied().fold(f64::NEG_INFINITY, f64::max);
    let mean = values.iter().sum::<f64>() / values.len() as f64;
    Value::Array(vec![
        number(lowest),
        number(if mean.abs() >= 1000.0 {
            mean.round()
        } else {
            mean
        }),
        number(highest),
    ])
}

/// What is kept of a worker's sample of its machine: the numbers of
/// [`MACHINE_COLUMNS`], then the space left on each disk by its path.
fn machine_sample(health: &Value) -> Value {
    let mut sample: Vec<Value> = MACHINE_COLUMNS
        .iter()
        .map(|name| match health.get(name) {
            Some(value @ (Value::Int(_) | Value::Float(_))) => value.clone(),
            _ => Value::Null,
        })
        .collect();
    sample.push(Value::Array(
        health
            .get("disks")
            .and_then(Value::as_array)
            .unwrap_or(&[])
            .iter()
            .filter_map(|disk| {
                Some(Value::Array(vec![
                    Value::from(disk.get("path")?.as_str()?),
                    Value::Int(disk.get("free_bytes")?.as_i64()?),
                ]))
            })
            .collect(),
    ));
    Value::Array(sample)
}

/// The summary of the samples of one machine over an hour, in the shape
/// of a sample: each number becomes its lowest, mean and highest.
fn machine_hour(samples: &[Value]) -> Value {
    let mut summarized: Vec<Value> = (0..MACHINE_COLUMNS.len())
        .map(|index| {
            let values: Vec<f64> = samples
                .iter()
                .filter_map(|sample| sample.as_array()?.get(index)?.as_f64())
                .collect();
            summary(&values)
        })
        .collect();
    let mut disks: Vec<(String, Vec<f64>)> = Vec::new();
    for sample in samples {
        let listed = sample
            .as_array()
            .and_then(|s| s.get(MACHINE_COLUMNS.len()))
            .and_then(Value::as_array)
            .unwrap_or(&[]);
        for disk in listed {
            let (Some(path), Some(free)) = (
                disk.as_array()
                    .and_then(|d| d.first())
                    .and_then(Value::as_str),
                disk.as_array()
                    .and_then(|d| d.get(1))
                    .and_then(Value::as_f64),
            ) else {
                continue;
            };
            match disks.iter_mut().find(|(known, _)| known == path) {
                Some((_, values)) => values.push(free),
                None => disks.push((path.to_string(), vec![free])),
            }
        }
    }
    summarized.push(Value::Array(
        disks
            .into_iter()
            .map(|(path, values)| Value::Array(vec![Value::from(path), summary(&values)]))
            .collect(),
    ));
    Value::Array(summarized)
}

/// The history of a machine as the site reads it: `rows` are a time
/// and a sample each, as they are kept. The disks become columns named
/// `disk_free_bytes:<path>`, in the order they are first seen.
pub fn machine_history(interval: i64, rows: &[(i64, String)]) -> Value {
    let parsed: Vec<(i64, Value)> = rows
        .iter()
        .filter_map(|(at, text)| Some((*at, ci_json::parse(text).ok()?)))
        .collect();
    let disks_of = |sample: &Value| -> Vec<(String, Value)> {
        sample
            .as_array()
            .and_then(|s| s.get(MACHINE_COLUMNS.len()))
            .and_then(Value::as_array)
            .unwrap_or(&[])
            .iter()
            .filter_map(|disk| {
                let disk = disk.as_array()?;
                Some((disk.first()?.as_str()?.to_string(), disk.get(1)?.clone()))
            })
            .collect()
    };
    let mut paths: Vec<String> = Vec::new();
    for (_, sample) in &parsed {
        for (path, _) in disks_of(sample) {
            if !paths.contains(&path) && paths.len() < MAX_DISKS {
                paths.push(path);
            }
        }
    }
    let mut columns: Vec<String> = vec!["at".to_string()];
    columns.extend(MACHINE_COLUMNS.iter().map(|name| name.to_string()));
    columns.extend(paths.iter().map(|path| format!("disk_free_bytes:{path}")));
    let rows = parsed
        .iter()
        .map(|(at, sample)| {
            let mut row = vec![Value::Int(*at)];
            for index in 0..MACHINE_COLUMNS.len() {
                row.push(
                    sample
                        .as_array()
                        .and_then(|s| s.get(index))
                        .cloned()
                        .unwrap_or(Value::Null),
                );
            }
            let disks = disks_of(sample);
            for path in &paths {
                row.push(
                    disks
                        .iter()
                        .find(|(known, _)| known == path)
                        .map_or(Value::Null, |(_, free)| free.clone()),
                );
            }
            Value::Array(row)
        })
        .collect();
    Value::object([
        ("interval_seconds", Value::Int(interval)),
        ("columns", Value::strings(columns)),
        ("rows", Value::Array(rows)),
    ])
}

/// A data point of a gauge, in OTLP's JSON.
fn point(time: &str, attributes: &[(&str, &str)], value: Value) -> Value {
    let member = match value {
        // OTLP's JSON writes a 64-bit whole number as a string.
        Value::Int(n) => ("asInt", Value::from(n.to_string())),
        other => ("asDouble", other),
    };
    Value::object([
        (
            "attributes",
            Value::Array(
                attributes
                    .iter()
                    .map(|(key, text)| {
                        Value::object([
                            ("key", Value::from(*key)),
                            (
                                "value",
                                Value::object([("stringValue", Value::from(*text))]),
                            ),
                        ])
                    })
                    .collect(),
            ),
        ),
        ("timeUnixNano", Value::from(time)),
        member,
    ])
}

/// Gathers data points by the name of their metric.
#[derive(Default)]
struct Metrics {
    /// Name, unit, data points.
    found: Vec<(&'static str, &'static str, Vec<Value>)>,
}

impl Metrics {
    fn add(&mut self, name: &'static str, unit: &'static str, point: Value) {
        match self.found.iter_mut().find(|(n, _, _)| *n == name) {
            Some((_, _, points)) => points.push(point),
            None => self.found.push((name, unit, vec![point])),
        }
    }

    /// The numbers of the sample of one machine.
    fn machine(&mut self, time: &str, health: &Value, attributes: &[(&str, &str)]) {
        for (member, name, unit) in [
            ("load1", "ros2ci.machine.load1", "1"),
            ("cpu_percent", "ros2ci.machine.cpu.utilization", "%"),
            ("memory_total_bytes", "ros2ci.machine.memory.total", "By"),
            (
                "memory_available_bytes",
                "ros2ci.machine.memory.available",
                "By",
            ),
        ] {
            if let Some(value @ (Value::Int(_) | Value::Float(_))) = health.get(member) {
                self.add(name, unit, point(time, attributes, value.clone()));
            }
        }
        for disk in health.get("disks").and_then(Value::as_array).unwrap_or(&[]) {
            let mut with_path = attributes.to_vec();
            with_path.push((
                "path",
                disk.get("path").and_then(Value::as_str).unwrap_or(""),
            ));
            for (member, name) in [
                ("total_bytes", "ros2ci.machine.disk.total"),
                ("free_bytes", "ros2ci.machine.disk.free"),
            ] {
                if let Some(value @ Value::Int(_)) = disk.get(member) {
                    self.add(name, "By", point(time, &with_path, value.clone()));
                }
            }
        }
    }

    /// The whole request, as OTLP's JSON.
    fn into_request(self) -> Value {
        let metrics = self
            .found
            .into_iter()
            .map(|(name, unit, points)| {
                Value::object([
                    ("name", Value::from(name)),
                    ("unit", Value::from(unit)),
                    (
                        "gauge",
                        Value::object([("dataPoints", Value::Array(points))]),
                    ),
                ])
            })
            .collect();
        Value::object([(
            "resourceMetrics",
            Value::Array(vec![Value::object([
                (
                    "resource",
                    Value::object([(
                        "attributes",
                        Value::Array(vec![Value::object([
                            ("key", Value::from("service.name")),
                            (
                                "value",
                                Value::object([("stringValue", Value::from("ros2ci-coordinator"))]),
                            ),
                        ])]),
                    )]),
                ),
                (
                    "scopeMetrics",
                    Value::Array(vec![Value::object([
                        ("scope", Value::object([("name", Value::from("ros2ci"))])),
                        ("metrics", Value::Array(metrics)),
                    ])]),
                ),
            ])]),
        )])
    }
}

/// The request that exports a sample of the system and of the workers.
fn otlp_request(unix_seconds: u64, current: &Value, workers: &[ShownWorker<'_>]) -> Value {
    let time = format!("{unix_seconds}000000000");
    let mut metrics = Metrics::default();
    for (group, member, name, unit) in [
        ("jobs", "queued", "ros2ci.jobs.queued", "{job}"),
        ("jobs", "running", "ros2ci.jobs.running", "{job}"),
        (
            "jobs",
            "oldest_queued_seconds",
            "ros2ci.jobs.oldest_queued",
            "s",
        ),
        (
            "publisher",
            "jobs_waiting",
            "ros2ci.publisher.jobs_waiting",
            "{job}",
        ),
        (
            "coordinator",
            "uptime_seconds",
            "ros2ci.coordinator.uptime",
            "s",
        ),
        (
            "coordinator",
            "memory_rss_bytes",
            "ros2ci.coordinator.memory.rss",
            "By",
        ),
        (
            "coordinator",
            "reconcile_ms",
            "ros2ci.coordinator.reconcile.duration",
            "ms",
        ),
        ("database", "size_bytes", "ros2ci.database.size", "By"),
        (
            "database",
            "connections",
            "ros2ci.database.connections",
            "{connection}",
        ),
        (
            "database",
            "round_trip_ms",
            "ros2ci.database.round_trip",
            "ms",
        ),
    ] {
        if let Some(value @ (Value::Int(_) | Value::Float(_))) =
            current.get(group).and_then(|g| g.get(member))
        {
            metrics.add(name, unit, point(&time, &[], value.clone()));
        }
    }
    for state in ["online", "silent"] {
        if let Some(value) = current.get("workers").and_then(|w| w.get(state)) {
            metrics.add(
                "ros2ci.workers",
                "{worker}",
                point(&time, &[("state", state)], value.clone()),
            );
        }
    }
    if let Some(machine) = current.get("coordinator").and_then(|c| c.get("machine")) {
        metrics.machine(&time, machine, &[("machine", "coordinator")]);
    }
    for shown in workers {
        if let Some(health) = &shown.health {
            let id = shown.worker.id.to_string();
            metrics.machine(
                &time,
                health,
                &[
                    ("machine", "worker"),
                    ("worker", &id),
                    ("pool", &shown.worker.pool),
                    ("name", &shown.worker.token_name),
                ],
            );
        }
    }
    metrics.into_request()
}

/// Whether a worker is left out of what the site shows: it has
/// registered again since, or it was told to stop and did. A silent
/// worker stays, as a problem, until it comes back, is drained, or its
/// token is revoked; only one that never named itself goes after an
/// hour. A worker with a job is always shown, and so is one that was
/// disconnected, until it is reconnected.
fn left_out(worker: &WorkerStatus, silent: bool) -> bool {
    !worker.disconnected
        && worker.job_id.is_none()
        && (worker.replaced
            || (worker.draining && silent)
            || (worker.identity.is_empty() && worker.silent_seconds >= NAMELESS_FORGOTTEN))
}

impl Coordinator {
    /// How long a worker may go without calling before it is silent:
    /// three of the calls it should have made.
    pub(super) fn worker_silent_seconds(&self) -> i64 {
        3 * self
            .settings
            .report_interval_seconds
            .max(self.settings.claim_interval_seconds)
    }

    /// Keeps what a worker said about its machine in a call, if it said
    /// anything. Trouble with it never fails the call.
    pub(super) fn note_worker_health(&self, worker_id: i64, body: &Value) {
        let Some(health) = body.get("health").and_then(clean_worker_health) else {
            return;
        };
        if let Err(e) = self.db.set_worker_health(worker_id, &health.to_json()) {
            eprintln!("error: keeping the health of worker {worker_id}: {e}");
        }
    }

    /// The workers the site shows, with what is wrong with each; see
    /// [`left_out`] for those it does not show.
    pub(super) fn shown_workers<'a>(&self, workers: &'a [WorkerStatus]) -> Vec<ShownWorker<'a>> {
        let silent_after = self.worker_silent_seconds();
        let mut shown = Vec::new();
        for worker in workers {
            let silent = worker.silent_seconds >= silent_after;
            if left_out(worker, silent) {
                continue;
            }
            let state = if worker.disconnected {
                "disconnected"
            } else if silent {
                "silent"
            } else if worker.draining {
                "draining"
            } else if worker.job_id.is_some() {
                "running"
            } else {
                "idle"
            };
            // What a silent worker said last says nothing of it now.
            let health = worker
                .health
                .as_deref()
                .filter(|_| {
                    !silent
                        && !worker.disconnected
                        && worker.health_seconds.is_some_and(|age| age < HEALTH_STALE)
                })
                .and_then(|text| ci_json::parse(text).ok());
            let mut problems = Vec::new();
            if worker.disconnected {
                // Cut off on purpose: nothing is wrong.
            } else if silent {
                problems.push((
                    "silent".to_string(),
                    match worker.job_id {
                        Some(job) => format!(
                            "has not called for {}, while running job {job}",
                            duration_text(worker.silent_seconds)
                        ),
                        None => format!(
                            "has not called for {}",
                            duration_text(worker.silent_seconds)
                        ),
                    },
                ));
            } else if let Some(health) = &health {
                problems.extend(machine_problems(health));
            }
            shown.push(ShownWorker {
                worker,
                state,
                health,
                problems,
                machine: machine_key(worker),
            });
        }
        shown
    }

    /// Everything that is wrong, in plain words.
    pub(super) fn problems(
        &self,
        workers: &[ShownWorker<'_>],
        waiting: &[Waiting],
    ) -> Vec<Problem> {
        let mut problems = Vec::new();
        if self.publisher.is_some() {
            let since = unix_now() as i64 - self.health.published_at.load(Ordering::Relaxed);
            if since >= UNPUBLISHED {
                let error = self
                    .health
                    .publish_error
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone();
                problems.push(problem(
                    "publisher".to_string(),
                    "publisher",
                    None,
                    format!(
                        "The site has not been published for {}{}",
                        duration_text(since),
                        if error.is_empty() {
                            String::new()
                        } else {
                            format!(": {error}")
                        }
                    ),
                ));
            }
        }
        problems.extend(
            self.health
                .webhook_trouble
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .iter()
                .cloned(),
        );
        let state = self.health.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(current) = &state.current {
            if let Some(machine) = current.get("coordinator").and_then(|c| c.get("machine")) {
                for (name, text) in machine_problems(machine) {
                    problems.push(problem(
                        format!("coordinator/{name}"),
                        "coordinator",
                        None,
                        format!("The coordinator: {text}"),
                    ));
                }
            }
            if let Some(database) = current.get("database") {
                if let (Some(used), Some(most)) = (
                    database.get("connections").and_then(Value::as_i64),
                    database.get("max_connections").and_then(Value::as_i64),
                ) {
                    if most > 0 && used * 100 / most >= CONNECTIONS_HIGH_PERCENT {
                        problems.push(problem(
                            "database/connections".to_string(),
                            "database",
                            None,
                            format!("PostgreSQL: {used} of its {most} connections are in use"),
                        ));
                    }
                }
            }
        }
        drop(state);
        for group in waiting {
            let served = workers.iter().any(|shown| {
                shown.state != "silent"
                    && shown.state != "disconnected"
                    && shown.state != "draining"
                    && shown.worker.pool == group.pool
                    && shown.worker.os == group.os
                    && shown.worker.arch == group.arch
            });
            if !served && group.oldest_seconds >= WAIT_WITHOUT_WORKER {
                problems.push(problem(
                    format!("queue/{}/{}/{}", group.pool, group.os, group.arch),
                    "queue",
                    None,
                    format!(
                        "{} for a worker of pool {}, {}/{}, and there is none; \
                         the oldest has waited {}",
                        if group.jobs == 1 {
                            "1 job waits".to_string()
                        } else {
                            format!("{} jobs wait", group.jobs)
                        },
                        group.pool,
                        group.os,
                        group.arch,
                        duration_text(group.oldest_seconds)
                    ),
                ));
            }
        }
        for shown in workers {
            for (name, text) in &shown.problems {
                problems.push(problem(
                    format!("worker/{}/{name}", shown.machine),
                    "worker",
                    Some(shown.worker.id),
                    format!(
                        "Worker {} ({}, pool {}): {text}",
                        shown.worker.id, shown.worker.token_name, shown.worker.pool
                    ),
                ));
            }
        }
        problems
    }

    /// The document of the System page: what is wrong, the newest
    /// sample, and a day of history.
    pub(super) fn health_document(&self, problems: &[Problem]) -> Value {
        let state = self.health.state.lock().unwrap_or_else(|e| e.into_inner());
        Value::object([
            (
                "problems",
                Value::Array(problems.iter().map(Problem::to_json).collect()),
            ),
            ("current", state.current.clone().unwrap_or(Value::Null)),
            (
                "history",
                Value::object([
                    (
                        "interval_seconds",
                        Value::Int(self.health.interval.as_secs() as i64),
                    ),
                    ("columns", Value::strings(COLUMNS)),
                    (
                        "rows",
                        Value::Array(state.history.iter().cloned().collect()),
                    ),
                ]),
            ),
        ])
    }

    /// The document of the 30 days of the System page: the summary of
    /// each hour.
    pub(super) fn health_hours_document(&self) -> Value {
        let state = self.health.state.lock().unwrap_or_else(|e| e.into_inner());
        Value::object([
            ("interval_seconds", Value::Int(3600)),
            ("columns", Value::strings(COLUMNS)),
            ("rows", Value::Array(state.hours.iter().cloned().collect())),
        ])
    }

    /// The hour the machines were last summarized for, in seconds since
    /// 1970, or 0 before the first.
    pub(super) fn machine_hour_done(&self) -> i64 {
        self.health
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .machine_hour
    }

    /// Summarizes the hour before the one `now` is in, for the system
    /// and for each machine, if that has not been done.
    fn summarize_hour(&self, now: i64) -> Result<(), String> {
        let err = |e: ci_postgres::Error| e.to_string();
        let hour = now / 3600 * 3600 - 3600;
        let system = {
            let state = self.health.state.lock().unwrap_or_else(|e| e.into_inner());
            let done = state
                .hours
                .back()
                .and_then(|row| row.as_array()?.first()?.as_i64())
                .unwrap_or(0);
            if done >= hour {
                None
            } else {
                let rows: Vec<&[Value]> = state
                    .history
                    .iter()
                    .filter_map(Value::as_array)
                    .filter(|row| {
                        row.first()
                            .and_then(Value::as_i64)
                            .is_some_and(|at| at >= hour && at < hour + 3600)
                    })
                    .collect();
                (!rows.is_empty()).then(|| {
                    let mut summarized = vec![Value::Int(hour)];
                    for index in 1..COLUMNS.len() {
                        let values: Vec<f64> = rows
                            .iter()
                            .filter_map(|row| row.get(index)?.as_f64())
                            .collect();
                        summarized.push(summary(&values));
                    }
                    Value::Array(summarized)
                })
            }
        };
        if let Some(row) = system {
            self.db
                .add_health_hour(hour, &row.to_json(), HOURS_KEPT)
                .map_err(err)?;
            let mut state = self.health.state.lock().unwrap_or_else(|e| e.into_inner());
            state.hours.push_back(row);
            while state.hours.len() > (HOURS_KEPT / 3600) as usize {
                state.hours.pop_front();
            }
        }
        if self.machine_hour_done() >= hour {
            return Ok(());
        }
        let samples = self
            .db
            .machine_samples_between(hour, hour + 3600)
            .map_err(err)?;
        let mut pairs = Vec::new();
        let mut start = 0;
        while start < samples.len() {
            let machine = &samples[start].0;
            let end = start
                + samples[start..]
                    .iter()
                    .take_while(|(name, _)| name == machine)
                    .count();
            let parsed: Vec<Value> = samples[start..end]
                .iter()
                .filter_map(|(_, text)| ci_json::parse(text).ok())
                .collect();
            pairs.push(Value::Array(vec![
                Value::from(machine.as_str()),
                Value::from(machine_hour(&parsed).to_json()),
            ]));
            start = end;
        }
        if !pairs.is_empty() {
            self.db
                .add_machine_hours(hour, &Value::Array(pairs).to_json(), HOURS_KEPT)
                .map_err(err)?;
        }
        self.health
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .machine_hour = hour;
        Ok(())
    }

    /// Samples the coordinator and PostgreSQL, keeps the sample, and
    /// exports it if there is somewhere to export to.
    pub fn health_step(&self) -> Result<(), String> {
        let err = |e: ci_postgres::Error| e.to_string();
        // What was kept before a restart is read once.
        let loaded = self
            .health
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .loaded;
        if !loaded {
            let rows: VecDeque<Value> = self
                .db
                .health_samples()
                .map_err(err)?
                .iter()
                .filter_map(|text| ci_json::parse(text).ok())
                .filter(|row| row.as_array().is_some_and(|r| r.len() == COLUMNS.len()))
                .collect();
            let hours: VecDeque<Value> = self
                .db
                .health_hours()
                .map_err(err)?
                .iter()
                .filter_map(|text| ci_json::parse(text).ok())
                .filter(|row| row.as_array().is_some_and(|r| r.len() == COLUMNS.len()))
                .collect();
            let mut state = self.health.state.lock().unwrap_or_else(|e| e.into_inner());
            state.history = rows;
            state.hours = hours;
            state.loaded = true;
        }

        let machine = ci_health::sample(&self.health.paths);
        let rss = ci_health::process_memory_bytes();
        let asked = Instant::now();
        let database = self.db.database_health().map_err(err)?;
        let round_trip_ms = asked.elapsed().as_secs_f64() * 1000.0;
        let counts = self.db.job_counts().map_err(err)?;
        let waiting = self.db.waiting_jobs().map_err(err)?;
        let all = self.db.workers().map_err(err)?;
        let workers = self.shown_workers(&all);
        let silent = workers.iter().filter(|w| w.state == "silent").count() as i64;
        let disconnected = workers.iter().filter(|w| w.state == "disconnected").count() as i64;
        let online = workers.len() as i64 - silent - disconnected;
        let oldest = waiting.iter().map(|w| w.oldest_seconds).max();
        let publish_waiting = self.health.publish_waiting.load(Ordering::Relaxed);
        let now = unix_now();
        let optional = |n: Option<u64>| n.map_or(Value::Null, |n| Value::Int(n as i64));

        let current = Value::object([
            ("at", Value::Int(now as i64)),
            (
                "coordinator",
                Value::object([
                    (
                        "uptime_seconds",
                        Value::Int(self.health.started.elapsed().as_secs() as i64),
                    ),
                    ("memory_rss_bytes", optional(rss)),
                    (
                        "reconcile_ms",
                        Value::Int(self.reconcile_millis.load(Ordering::Relaxed) as i64),
                    ),
                    ("machine", machine.to_json()),
                ]),
            ),
            (
                "database",
                Value::object([
                    ("size_bytes", Value::Int(database.size_bytes)),
                    ("connections", Value::Int(database.connections)),
                    ("max_connections", Value::Int(database.max_connections)),
                    ("round_trip_ms", Value::Float(round_trip_ms)),
                ]),
            ),
            (
                "jobs",
                Value::object([
                    ("queued", Value::Int(counts.queued)),
                    ("running", Value::Int(counts.running)),
                    (
                        "oldest_queued_seconds",
                        oldest.map_or(Value::Null, Value::Int),
                    ),
                ]),
            ),
            (
                "workers",
                Value::object([
                    ("online", Value::Int(online)),
                    ("silent", Value::Int(silent)),
                ]),
            ),
            (
                "publisher",
                Value::object([
                    ("on", Value::Bool(self.publisher.is_some())),
                    ("jobs_waiting", Value::Int(publish_waiting)),
                ]),
            ),
        ]);
        let disk = machine.disks.first();
        let row = Value::Array(vec![
            Value::Int(now as i64),
            Value::Int(counts.queued),
            Value::Int(counts.running),
            Value::Int(online),
            Value::Int(silent),
            machine.load1.map_or(Value::Null, Value::Float),
            optional(machine.memory_available_bytes),
            optional(disk.map(|d| d.free_bytes)),
            optional(rss),
            Value::Int(database.size_bytes),
            Value::Int(database.connections),
            Value::Float((round_trip_ms * 10.0).round() / 10.0),
            Value::Int(publish_waiting),
        ]);
        self.db.add_health_sample(&row.to_json()).map_err(err)?;
        // One sample of each machine that has said how it is doing.
        let mut seen: Vec<&str> = Vec::new();
        let mut pairs = Vec::new();
        for shown in &workers {
            if let Some(health) = &shown.health {
                if !seen.contains(&shown.machine.as_str()) {
                    seen.push(&shown.machine);
                    pairs.push(Value::Array(vec![
                        Value::from(shown.machine.as_str()),
                        Value::from(machine_sample(health).to_json()),
                    ]));
                }
            }
        }
        if !pairs.is_empty() {
            self.db
                .add_machine_samples(
                    now as i64,
                    &Value::Array(pairs).to_json(),
                    MACHINE_SAMPLES_KEPT,
                )
                .map_err(err)?;
        }
        let request = self
            .health
            .otlp
            .as_ref()
            .map(|_| otlp_request(now, &current, &workers));
        {
            let mut state = self.health.state.lock().unwrap_or_else(|e| e.into_inner());
            state.current = Some(current);
            state.history.push_back(row);
            while state.history.len() > HISTORY {
                state.history.pop_front();
            }
        }
        self.summarize_hour(now as i64)?;
        if let (Some(otlp), Some(request)) = (&self.health.otlp, request) {
            otlp.send(&request)
                .map_err(|e| format!("exporting metrics to {}: {e}", otlp.url.host_header()))?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn health(disk_total: i64, disk_free: i64, memory_total: i64, memory_available: i64) -> Value {
        Value::object([
            ("cpus", Value::Int(4)),
            ("load1", Value::Float(0.5)),
            ("memory_total_bytes", Value::Int(memory_total)),
            ("memory_available_bytes", Value::Int(memory_available)),
            (
                "disks",
                Value::Array(vec![Value::object([
                    ("path", Value::from("/work")),
                    ("total_bytes", Value::Int(disk_total)),
                    ("free_bytes", Value::Int(disk_free)),
                ])]),
            ),
        ])
    }

    #[test]
    fn a_full_disk_and_low_memory_are_problems() {
        let machine_problems = |health: &Value| -> Vec<String> {
            super::machine_problems(health)
                .into_iter()
                .map(|(_, text)| text)
                .collect()
        };
        assert_eq!(
            super::machine_problems(&health(1000, 0, 1000, 10))
                .into_iter()
                .map(|(name, _)| name)
                .collect::<Vec<_>>(),
            ["disk:/work", "memory"]
        );
        assert!(machine_problems(&health(1000, 500, 1000, 500)).is_empty());
        // 94% full is not yet a problem; 95% is.
        assert!(machine_problems(&health(1000, 60, 1000, 500)).is_empty());
        assert_eq!(
            machine_problems(&health(100_000_000_000, 2_000_000_000, 1000, 500)),
            ["the disk that holds /work is 98% full, with 2.0 GB left"]
        );
        assert_eq!(
            machine_problems(&health(1000, 0, 1000, 500)),
            ["the disk that holds /work is 100% full, with 0 bytes left"]
        );
        assert_eq!(
            machine_problems(&health(1000, 500, 16_000_000_000, 400_000_000)),
            ["only 400 MB of 16 GB of memory is available"]
        );
        // Numbers that are missing are not problems.
        assert!(machine_problems(&Value::object([("cpus", Value::Int(1))])).is_empty());
        assert!(machine_problems(&health(0, 0, 0, 0)).is_empty());
    }

    #[test]
    fn what_a_worker_says_is_cleaned() {
        let said = ci_json::parse(
            r#"{"cpus": 8, "load1": 1.5, "cpu_percent": 250, "memory_total_bytes": -4,
                "memory_available_bytes": 100, "extra": "<script>",
                "disks": [{"path": "/work", "total_bytes": 10, "free_bytes": 20},
                          {"path": "", "total_bytes": 10, "free_bytes": 2},
                          {"path": "/a\nb", "total_bytes": 10, "free_bytes": 2},
                          {"path": "/x", "total_bytes": "many", "free_bytes": 2},
                          "nonsense"]}"#,
        )
        .unwrap();
        assert_eq!(
            clean_worker_health(&said).unwrap().to_json(),
            r#"{"cpus":8,"load1":1.5,"cpu_percent":null,"memory_total_bytes":null,"memory_available_bytes":100,"disks":[{"path":"/work","total_bytes":10,"free_bytes":10}]}"#
        );
        assert!(clean_worker_health(&Value::from("full")).is_none());
        let many = Value::object([(
            "disks",
            Value::Array(
                (0..40)
                    .map(|n| {
                        Value::object([
                            ("path", Value::from(format!("/d{n}"))),
                            ("total_bytes", Value::Int(1)),
                            ("free_bytes", Value::Int(1)),
                        ])
                    })
                    .collect(),
            ),
        )]);
        let cleaned = clean_worker_health(&many).unwrap();
        assert_eq!(
            cleaned.get("disks").unwrap().as_array().unwrap().len(),
            MAX_DISKS
        );
    }

    #[test]
    fn an_hour_is_summarized_as_lowest_mean_and_highest() {
        assert_eq!(summary(&[]), Value::Null);
        assert_eq!(summary(&[3.0, 1.0, 2.0]).to_json(), "[1,2,3]");
        assert_eq!(summary(&[0.5, 0.25]).to_json(), "[0.25,0.38,0.5]");
        assert_eq!(summary(&[1000.0, 2001.0]).to_json(), "[1000,1501,2001]");
        let first = machine_sample(&health(1000, 400, 1000, 500));
        assert_eq!(first.to_json(), r#"[0.5,null,500,[["/work",400]]]"#);
        let second = machine_sample(&health(1000, 200, 1000, 300));
        assert_eq!(
            machine_hour(&[first.clone(), second.clone()]).to_json(),
            r#"[[0.5,0.5,0.5],null,[300,400,500],[["/work",[200,300,400]]]]"#
        );
        let history = machine_history(
            60,
            &[(60, first.to_json()), (120, "[1,2,3,[]]".to_string())],
        );
        assert_eq!(
            history.to_json(),
            r#"{"interval_seconds":60,"columns":["at","load1","cpu_percent","memory_available_bytes","disk_free_bytes:/work"],"rows":[[60,0.5,null,500,400],[120,1,2,3,null]]}"#
        );
    }

    #[test]
    fn a_silent_worker_stays_until_it_is_drained() {
        let worker = |identity: &str, silent_seconds: i64| WorkerStatus {
            id: 1,
            token_id: 1,
            token_name: "builder".to_string(),
            pool: "release".to_string(),
            os: "linux".to_string(),
            arch: "amd64".to_string(),
            registered_at: String::new(),
            last_seen_at: String::new(),
            draining: false,
            job_id: None,
            silent_seconds,
            replaced: false,
            health: None,
            health_seconds: None,
            identity: identity.to_string(),
            disconnected: false,
        };
        // Silent for a month: still shown.
        assert!(!left_out(&worker("one", 30 * 86400), true));
        // Drained, or started again since: gone.
        let mut drained = worker("one", 30 * 86400);
        drained.draining = true;
        assert!(left_out(&drained, true));
        let mut replaced = worker("one", 5);
        replaced.replaced = true;
        assert!(left_out(&replaced, false));
        // Disconnected: shown until it is reconnected, even when drained.
        let mut cut_off = worker("one", 30 * 86400);
        cut_off.disconnected = true;
        cut_off.draining = true;
        assert!(!left_out(&cut_off, true));
        // Never with a job in hand.
        drained.job_id = Some(7);
        assert!(!left_out(&drained, true));
        // One that never named itself goes after an hour.
        assert!(!left_out(&worker("", 3599), true));
        assert!(left_out(&worker("", 3600), true));
    }

    #[test]
    fn sizes_and_times_in_words() {
        assert_eq!(bytes_text(0), "0 bytes");
        assert_eq!(bytes_text(999), "999 bytes");
        assert_eq!(bytes_text(1500), "1.5 kB");
        assert_eq!(bytes_text(25_000_000), "25 MB");
        assert_eq!(bytes_text(3_000_000_000_000_000), "3000 TB");
        assert_eq!(duration_text(45), "45 seconds");
        assert_eq!(duration_text(600), "10 minutes");
        assert_eq!(duration_text(3 * 3600), "3 hours");
        assert_eq!(duration_text(47 * 3600), "47 hours");
        assert_eq!(duration_text(9 * 86400 + 5), "9 days");
    }

    #[test]
    fn the_export_is_otlp_json() {
        let current = ci_json::parse(
            r#"{"jobs": {"queued": 3, "running": 1, "oldest_queued_seconds": null},
                "database": {"size_bytes": 1000, "round_trip_ms": 0.5},
                "workers": {"online": 2, "silent": 1},
                "coordinator": {"uptime_seconds": 60,
                    "machine": {"load1": 0.25, "disks": [
                        {"path": "/data", "total_bytes": 100, "free_bytes": 40}]}}}"#,
        )
        .unwrap();
        let request = otlp_request(1_800_000_000, &current, &[]);
        let scope = &request.get("resourceMetrics").unwrap().as_array().unwrap()[0]
            .get("scopeMetrics")
            .unwrap()
            .as_array()
            .unwrap()[0];
        let metrics = scope.get("metrics").unwrap().as_array().unwrap();
        let named = |name: &str| {
            metrics
                .iter()
                .find(|m| m.get("name").and_then(Value::as_str) == Some(name))
                .unwrap_or_else(|| panic!("no metric {name}"))
                .get("gauge")
                .unwrap()
                .get("dataPoints")
                .unwrap()
                .as_array()
                .unwrap()
                .to_vec()
        };
        assert_eq!(
            named("ros2ci.jobs.queued")[0].to_json(),
            r#"{"attributes":[],"timeUnixNano":"1800000000000000000","asInt":"3"}"#
        );
        assert_eq!(
            named("ros2ci.database.round_trip")[0].get("asDouble"),
            Some(&Value::Float(0.5))
        );
        assert_eq!(named("ros2ci.workers").len(), 2);
        assert_eq!(
            named("ros2ci.machine.disk.free")[0].to_json(),
            r#"{"attributes":[{"key":"machine","value":{"stringValue":"coordinator"}},{"key":"path","value":{"stringValue":"/data"}}],"timeUnixNano":"1800000000000000000","asInt":"40"}"#
        );
        // What has no number is left out, not sent as nothing.
        assert!(!metrics
            .iter()
            .any(|m| m.get("name").and_then(Value::as_str) == Some("ros2ci.jobs.oldest_queued")));
    }
}
