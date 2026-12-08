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

/// A worker that has not called for this long is not shown at all.
const WORKER_FORGOTTEN: i64 = 3600;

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
}

#[derive(Default)]
struct State {
    /// The newest sample, in full.
    current: Option<Value>,
    /// One row of numbers for each sample kept, oldest first.
    history: VecDeque<Value>,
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

fn unix_now() -> u64 {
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
        s => format!("{} hours", s / 3600),
    }
}

/// What is wrong with a machine, going by its sample: a disk that is
/// nearly full, or too little memory.
fn machine_problems(health: &Value) -> Vec<String> {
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
            problems.push(format!(
                "the disk that holds {} is {used}% full, with {} left",
                disk.get("path").and_then(Value::as_str).unwrap_or("?"),
                bytes_text(free)
            ));
        }
    }
    if let (Some(total), Some(available)) = (
        whole(health, "memory_total_bytes"),
        whole(health, "memory_available_bytes"),
    ) {
        if total > 0 && (available as u128 * 100 / total as u128) < MEMORY_LOW_PERCENT as u128 {
            problems.push(format!(
                "only {} of {} of memory is available",
                bytes_text(available),
                bytes_text(total)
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
    /// What is wrong with it, in plain words.
    pub problems: Vec<String>,
}

fn problem(about: &str, worker: Option<i64>, text: String) -> Value {
    Value::object([
        ("about", Value::from(about)),
        ("worker_id", worker.map_or(Value::Null, Value::Int)),
        ("text", Value::from(text)),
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

    /// The workers the site shows, with what is wrong with each. A
    /// worker is left out when it has registered again since, when it
    /// was told to stop and did, or when it has been silent for an hour.
    pub(super) fn shown_workers<'a>(&self, workers: &'a [WorkerStatus]) -> Vec<ShownWorker<'a>> {
        let silent_after = self.worker_silent_seconds();
        let mut shown = Vec::new();
        for worker in workers {
            let silent = worker.silent_seconds >= silent_after;
            if worker.job_id.is_none()
                && (worker.replaced
                    || worker.silent_seconds >= WORKER_FORGOTTEN
                    || (worker.draining && silent))
            {
                continue;
            }
            let state = if silent {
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
                .filter(|_| !silent && worker.health_seconds.is_some_and(|age| age < HEALTH_STALE))
                .and_then(|text| ci_json::parse(text).ok());
            let mut problems = Vec::new();
            if silent {
                problems.push(match worker.job_id {
                    Some(job) => format!(
                        "has not called for {}, while running job {job}",
                        duration_text(worker.silent_seconds)
                    ),
                    None => format!(
                        "has not called for {}",
                        duration_text(worker.silent_seconds)
                    ),
                });
            } else if let Some(health) = &health {
                problems.extend(machine_problems(health));
            }
            shown.push(ShownWorker {
                worker,
                state,
                health,
                problems,
            });
        }
        shown
    }

    /// Everything that is wrong, in plain words.
    pub(super) fn problems(&self, workers: &[ShownWorker<'_>], waiting: &[Waiting]) -> Vec<Value> {
        let mut problems = Vec::new();
        let state = self.health.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(current) = &state.current {
            if let Some(machine) = current.get("coordinator").and_then(|c| c.get("machine")) {
                for text in machine_problems(machine) {
                    problems.push(problem(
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
                    && shown.state != "draining"
                    && shown.worker.pool == group.pool
                    && shown.worker.os == group.os
                    && shown.worker.arch == group.arch
            });
            if !served && group.oldest_seconds >= WAIT_WITHOUT_WORKER {
                problems.push(problem(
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
            for text in &shown.problems {
                problems.push(problem(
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
    pub(super) fn health_document(&self, problems: Vec<Value>) -> Value {
        let state = self.health.state.lock().unwrap_or_else(|e| e.into_inner());
        Value::object([
            ("problems", Value::Array(problems)),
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
            let mut state = self.health.state.lock().unwrap_or_else(|e| e.into_inner());
            state.history = rows;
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
        let online = workers.len() as i64 - silent;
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
    fn sizes_and_times_in_words() {
        assert_eq!(bytes_text(0), "0 bytes");
        assert_eq!(bytes_text(999), "999 bytes");
        assert_eq!(bytes_text(1500), "1.5 kB");
        assert_eq!(bytes_text(25_000_000), "25 MB");
        assert_eq!(bytes_text(3_000_000_000_000_000), "3000 TB");
        assert_eq!(duration_text(45), "45 seconds");
        assert_eq!(duration_text(600), "10 minutes");
        assert_eq!(duration_text(3 * 3600), "3 hours");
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
