// Copyright 2026 The ros2ci authors
// SPDX-License-Identifier: Apache-2.0

//! Alerts: telling someone when something is wrong.
//!
//! The coordinator looks at the list of problems every few seconds. A
//! problem that has stood for a while is announced, one that has been
//! gone for a while is announced as cleared, and one that still stands
//! is announced again now and then. An announcement is an HTTPS `POST`
//! of one JSON document to each webhook the coordinator is given; no
//! forge, chat service or mail server is assumed.
//!
//! The problems that stand and the messages that have yet to reach a
//! webhook are kept in the database, and a change is written together
//! with the messages that tell of it. So a restart neither loses a
//! message nor sends one twice, and a webhook that is down gets what it
//! missed, in order, when it is back. A receiver can still see a
//! message twice when its answer is lost on the way; each message has a
//! number for telling that.

use std::sync::Mutex;
use std::time::Duration;

use ci_crypto::{hex_encode, hmac_sha256, sha256};
use ci_http::server::{Request as Asked, Response};
use ci_http::{Body, Request};
use ci_json::Value;
use ci_net::{Connector, Url};
use ci_s3::Utc;

use super::health::{unix_now, Problem};
use super::{json_ok, Coordinator, Reject};
use crate::db::{AlertChanges, AlertMessage, ProblemRow};

/// The version of the document a webhook is sent.
const DOCUMENT_VERSION: i64 = 1;

/// The delay before a message that failed is tried again; it doubles
/// each time, up to an hour.
const FIRST_RETRY: i64 = 10;
const LONGEST_RETRY: i64 = 3600;

/// A message is given up on after this long, in seconds.
const GIVE_UP: i64 = 24 * 3600;

/// A webhook is a problem once a message for it has failed this often.
const TRIES_BEFORE_PROBLEM: i64 = 3;

/// Somewhere that takes alerts.
pub struct Webhook {
    connector: Connector,
    url: Url,
    /// A short name for it that gives nothing of its address away: the
    /// address of a webhook often holds a secret.
    pub key: String,
    /// The host it is at, for telling people which one is meant.
    pub host: String,
}

pub struct Alerts {
    pub webhooks: Vec<Webhook>,
    /// How long a problem stands before it is announced, in seconds.
    pub after: i64,
    /// How long a problem is gone before it is announced as cleared.
    pub clear_after: i64,
    /// How often a problem that still stands is announced again; 0 for
    /// never.
    pub remind: i64,
    /// How often an `alive` event is sent; 0 for never.
    pub alive: i64,
    /// The address of the site, sent with every message.
    pub site: Option<String>,
    authorization: Option<String>,
    secret: Option<String>,
    /// When the last `alive` event was sent.
    alive_at: Mutex<i64>,
    /// What went wrong with the last `alive` event, said once.
    alive_error: Mutex<String>,
}

impl Alerts {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        connector: &Connector,
        urls: &[String],
        after: i64,
        clear_after: i64,
        remind: i64,
        alive: i64,
        site: Option<String>,
        authorization: Option<String>,
        secret: Option<String>,
    ) -> Result<Alerts, String> {
        let mut webhooks = Vec::new();
        for (index, text) in urls.iter().enumerate() {
            // The address is not repeated in the error: it may hold a secret.
            let url = Url::parse(text).map_err(|_| {
                format!(
                    "address {} is not one: it must start with http:// or https://, \
                     name a host, and hold no user name, space or control character",
                    index + 1
                )
            })?;
            let key = hex_encode(&sha256(text.as_bytes())[..4]);
            if webhooks.iter().any(|known: &Webhook| known.key == key) {
                return Err("the same address is given twice".to_string());
            }
            webhooks.push(Webhook {
                connector: connector.clone(),
                host: url.host_header(),
                url,
                key,
            });
        }
        Ok(Alerts {
            webhooks,
            after,
            clear_after,
            remind,
            alive,
            site,
            authorization,
            secret,
            alive_at: Mutex::new(0),
            alive_error: Mutex::new(String::new()),
        })
    }

    /// How often the problems are looked at: often enough that the
    /// delays are kept to within a quarter.
    pub fn step_interval(&self) -> Duration {
        Duration::from_secs((self.after.min(self.clear_after) / 4).clamp(1, 5) as u64)
    }

    /// Sends one document to one webhook.
    fn post(&self, webhook: &Webhook, event: &str, body: &str) -> Result<(), String> {
        let host = webhook.url.host_header();
        let signature = self.secret.as_ref().map(|secret| {
            format!(
                "sha256={}",
                hex_encode(&hmac_sha256(secret.as_bytes(), body.as_bytes()))
            )
        });
        let mut request = Request::new("POST", &webhook.url.target, &host)
            .header("content-type", "application/json")
            .header("user-agent", "ros2ci-coordinator")
            .header("x-ros2ci-event", event)
            .body(Body::Bytes(body.as_bytes()));
        if let Some(authorization) = &self.authorization {
            request = request.header("Authorization", authorization);
        }
        if let Some(signature) = &signature {
            request = request.header("x-ros2ci-signature", signature);
        }
        let mut response = webhook
            .connector
            .send(&webhook.url, request)
            .map_err(|e| e.to_string())?;
        // The answer is read so that the connection ends cleanly; what
        // it says is of no use, and is not ours to repeat.
        let _ = response.body_text(2048);
        match response.status {
            200..=299 => Ok(()),
            status => Err(format!("it answered {status}")),
        }
    }
}

fn iso(seconds: i64) -> String {
    Utc::from_unix(seconds.max(0) as u64).iso()
}

/// A problem as a message tells of it.
#[derive(Debug, Clone, PartialEq)]
struct Told {
    key: String,
    about: String,
    worker_id: Option<i64>,
    text: String,
    since: i64,
}

impl Told {
    fn to_json(&self) -> Value {
        Value::object([
            ("id", Value::from(self.key.as_str())),
            ("about", Value::from(self.about.as_str())),
            ("worker_id", self.worker_id.map_or(Value::Null, Value::Int)),
            ("text", Value::from(self.text.as_str())),
            ("since", Value::from(iso(self.since))),
        ])
    }
}

/// The document of one event. The number of the message is put in when
/// it is sent.
fn document(
    event: &str,
    now: i64,
    site: Option<&str>,
    problem: Option<&Told>,
    open: &[Told],
) -> Value {
    let mut members = vec![
        ("version", Value::Int(DOCUMENT_VERSION)),
        ("event", Value::from(event)),
        ("at", Value::from(iso(now))),
        ("site", site.map_or(Value::Null, Value::from)),
    ];
    if let Some(problem) = problem {
        members.push(("problem", problem.to_json()));
    }
    members.push((
        "open",
        Value::Array(open.iter().map(Told::to_json).collect()),
    ));
    Value::object(members)
}

/// The problems that have been announced and not cleared.
fn announced(rows: &[ProblemRow]) -> Vec<Told> {
    rows.iter()
        .filter(|row| row.announced_at.is_some())
        .map(|row| Told {
            key: row.key.clone(),
            about: row.about.clone(),
            worker_id: row.worker_id,
            text: row.text.clone(),
            since: row.first_seen,
        })
        .collect()
}

/// How the problems are timed.
#[derive(Debug, Clone, Copy)]
struct Timing {
    after: i64,
    clear_after: i64,
    remind: i64,
}

/// What a look at the problems changes: `rows` is what is kept, and
/// `current` what is wrong now. `webhooks` are the names of the
/// webhooks; a webhook is not sent the news of its own trouble.
fn decide(
    now: i64,
    rows: &[ProblemRow],
    current: &[Problem],
    timing: Timing,
    webhooks: &[&str],
    site: Option<&str>,
) -> AlertChanges {
    let mut changes = AlertChanges::default();
    // Each problem as it is after this look, and what is told of it.
    let mut after: Vec<(Told, bool)> = Vec::new();
    let mut events: Vec<(&str, Told)> = Vec::new();
    for row in rows {
        let now_wrong = current.iter().find(|problem| problem.key == row.key);
        let mut told = Told {
            key: row.key.clone(),
            about: row.about.clone(),
            worker_id: row.worker_id,
            text: row.text.clone(),
            since: row.first_seen,
        };
        let mut is_announced = row.announced_at.is_some();
        match now_wrong {
            Some(problem) => {
                told.about = problem.about.clone();
                told.worker_id = problem.worker_id;
                told.text = problem.text.clone();
                match row.announced_at {
                    None if now - row.first_seen >= timing.after => {
                        changes.announced.push(row.key.clone());
                        events.push(("appeared", told.clone()));
                        is_announced = true;
                    }
                    Some(at)
                        if timing.remind > 0
                            && now - row.reminded_at.unwrap_or(at) >= timing.remind =>
                    {
                        changes.reminded.push(row.key.clone());
                        events.push(("reminder", told.clone()));
                    }
                    _ => {}
                }
            }
            None if now - row.last_seen >= timing.clear_after => {
                changes.gone.push(row.key.clone());
                // What was never announced goes without a word.
                if is_announced {
                    events.push(("cleared", told));
                }
                continue;
            }
            None => {}
        }
        after.push((told, is_announced));
    }
    for problem in current {
        changes.seen.push((
            problem.key.clone(),
            problem.about.clone(),
            problem.worker_id,
            problem.text.clone(),
        ));
        if !rows.iter().any(|row| row.key == problem.key) {
            let told = Told {
                key: problem.key.clone(),
                about: problem.about.clone(),
                worker_id: problem.worker_id,
                text: problem.text.clone(),
                since: now,
            };
            let at_once = timing.after <= 0;
            if at_once {
                changes.announced.push(problem.key.clone());
                events.push(("appeared", told.clone()));
            }
            after.push((told, at_once));
        }
    }
    let open: Vec<Told> = after
        .into_iter()
        .filter(|(_, is_announced)| *is_announced)
        .map(|(told, _)| told)
        .collect();
    for (event, told) in &events {
        let body = document(event, now, site, Some(told), &open).to_json();
        for webhook in webhooks {
            if told.key != format!("webhook/{webhook}") {
                changes.messages.push((webhook.to_string(), body.clone()));
            }
        }
    }
    changes
}

/// The body of a message as it is sent: what was kept, with the
/// message's number.
fn numbered(message: &AlertMessage) -> (String, String) {
    let Ok(Value::Object(mut members)) = ci_json::parse(&message.body) else {
        return ("unknown".to_string(), message.body.clone());
    };
    let event = members
        .iter()
        .find(|(name, _)| name == "event")
        .and_then(|(_, value)| value.as_str())
        .unwrap_or("unknown")
        .to_string();
    members.insert(
        1.min(members.len()),
        ("id".to_string(), Value::Int(message.id)),
    );
    (event, Value::Object(members).to_json())
}

impl Coordinator {
    /// Looks at what is wrong, keeps it, queues the messages that
    /// follow, and sends what is due.
    pub fn alert_step(&self) -> Result<(), String> {
        let err = |e: ci_postgres::Error| e.to_string();
        let alerts = &self.alerts;
        let now = unix_now() as i64;
        let all = self.db.workers().map_err(err)?;
        let shown = self.shown_workers(&all);
        let waiting = self.db.waiting_jobs().map_err(err)?;
        let current = self.problems(&shown, &waiting);
        let rows = self.db.problem_rows().map_err(err)?;
        let names: Vec<&str> = alerts.webhooks.iter().map(|w| w.key.as_str()).collect();
        let changes = decide(
            now,
            &rows,
            &current,
            Timing {
                after: alerts.after,
                clear_after: alerts.clear_after,
                remind: alerts.remind,
            },
            &names,
            alerts.site.as_deref(),
        );
        if changes != AlertChanges::default() {
            self.db.apply_alert_changes(now, &changes).map_err(err)?;
        }
        if alerts.webhooks.is_empty() {
            return Ok(());
        }
        self.deliver_alerts(now)?;
        if alerts.alive > 0 {
            let due = {
                let mut at = alerts.alive_at.lock().unwrap_or_else(|e| e.into_inner());
                let due = now - *at >= alerts.alive;
                if due {
                    *at = now;
                }
                due
            };
            if due {
                let open = announced(&self.db.problem_rows().map_err(err)?);
                let body = document("alive", now, alerts.site.as_deref(), None, &open).to_json();
                let mut trouble = String::new();
                for webhook in &alerts.webhooks {
                    if let Err(e) = alerts.post(webhook, "alive", &body) {
                        trouble = format!("the webhook at {}: {e}", webhook.host);
                    }
                }
                let mut last = alerts.alive_error.lock().unwrap_or_else(|e| e.into_inner());
                if !trouble.is_empty() && *last != trouble {
                    eprintln!("alerts: an alive event was not taken: {trouble}");
                }
                *last = trouble;
            }
        }
        Ok(())
    }

    /// Sends the messages that are due, each webhook's in order: one
    /// that fails holds back those behind it.
    fn deliver_alerts(&self, now: i64) -> Result<(), String> {
        let err = |e: ci_postgres::Error| e.to_string();
        let alerts = &self.alerts;
        let mut held: Vec<&str> = Vec::new();
        // For each webhook in trouble: its first error and how many wait.
        let mut waiting: Vec<(&Webhook, String, usize)> = Vec::new();
        let messages = self.db.alert_messages().map_err(err)?;
        for message in &messages {
            let Some(webhook) = alerts.webhooks.iter().find(|w| w.key == message.webhook) else {
                // Its webhook is no longer one the coordinator is given.
                self.db.drop_alert_message(message.id).map_err(err)?;
                continue;
            };
            if held.contains(&webhook.key.as_str()) {
                if let Some(entry) = waiting.iter_mut().find(|(w, _, _)| w.key == webhook.key) {
                    entry.2 += 1;
                }
                continue;
            }
            if now - message.created_at >= GIVE_UP {
                eprintln!(
                    "alerts: gave up on message {} for the webhook at {} after a day: {}",
                    message.id, webhook.host, message.error
                );
                self.db.drop_alert_message(message.id).map_err(err)?;
                continue;
            }
            let mut failed = None;
            if message.next_try_at <= now {
                let (event, body) = numbered(message);
                match alerts.post(webhook, &event, &body) {
                    Ok(()) => {
                        if message.tries > 0 {
                            eprintln!(
                                "alerts: the webhook at {} takes messages again",
                                webhook.host
                            );
                        }
                        self.db.drop_alert_message(message.id).map_err(err)?;
                        continue;
                    }
                    Err(error) => {
                        if message.tries == 0 {
                            eprintln!(
                                "alerts: the webhook at {} did not take message {}: {error}",
                                webhook.host, message.id
                            );
                        }
                        let delay = (FIRST_RETRY << message.tries.clamp(0, 16)).min(LONGEST_RETRY);
                        self.db
                            .alert_message_failed(message.id, now + delay, &error)
                            .map_err(err)?;
                        failed = Some((message.tries + 1, error));
                    }
                }
            }
            held.push(&webhook.key);
            let (tries, error) = failed.unwrap_or((message.tries, message.error.clone()));
            if tries >= TRIES_BEFORE_PROBLEM {
                waiting.push((webhook, error, 1));
            }
        }
        let trouble = waiting
            .into_iter()
            .map(|(webhook, error, count)| Problem {
                key: format!("webhook/{}", webhook.key),
                about: "webhook".to_string(),
                worker_id: None,
                text: format!(
                    "The alert webhook at {} does not take messages: {error}. {}.",
                    webhook.host,
                    if count == 1 {
                        "1 message waits for it".to_string()
                    } else {
                        format!("{count} messages wait for it")
                    }
                ),
            })
            .collect();
        *self
            .health
            .webhook_trouble
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = trouble;
        Ok(())
    }

    /// The admin API's view of alerts: the problems kept and what waits
    /// for each webhook.
    pub(super) fn alert_status(&self) -> Result<Response, Reject> {
        let now = unix_now() as i64;
        let rows = self.db.problem_rows()?;
        let messages = self.db.alert_messages()?;
        let alerts = &self.alerts;
        let webhooks = alerts
            .webhooks
            .iter()
            .map(|webhook| {
                let mine: Vec<&AlertMessage> = messages
                    .iter()
                    .filter(|message| message.webhook == webhook.key)
                    .collect();
                Value::object([
                    ("host", Value::from(webhook.host.as_str())),
                    ("messages_waiting", Value::Int(mine.len() as i64)),
                    (
                        "oldest_waiting_seconds",
                        mine.first()
                            .map_or(Value::Null, |m| Value::Int(now - m.created_at)),
                    ),
                    (
                        "last_error",
                        Value::from(mine.first().map_or("", |m| m.error.as_str())),
                    ),
                ])
            })
            .collect();
        let problems = rows
            .iter()
            .map(|row| {
                Value::object([
                    ("id", Value::from(row.key.as_str())),
                    ("text", Value::from(row.text.as_str())),
                    ("since", Value::from(iso(row.first_seen))),
                    (
                        "standing",
                        Value::Bool(now - row.last_seen < alerts.clear_after.max(30)),
                    ),
                    (
                        "announced_at",
                        row.announced_at
                            .map_or(Value::Null, |at| Value::from(iso(at))),
                    ),
                ])
            })
            .collect();
        Ok(json_ok(Value::object([
            ("announce_after_seconds", Value::Int(alerts.after)),
            ("clear_after_seconds", Value::Int(alerts.clear_after)),
            ("remind_seconds", Value::Int(alerts.remind)),
            ("alive_seconds", Value::Int(alerts.alive)),
            ("webhooks", Value::Array(webhooks)),
            ("problems", Value::Array(problems)),
        ])))
    }

    /// Sends a `test` event to every webhook now, and says how each
    /// answered.
    pub(super) fn alert_test(
        &self,
        admin: &str,
        _request: &mut Asked<'_>,
    ) -> Result<Response, Reject> {
        let alerts = &self.alerts;
        let now = unix_now() as i64;
        let open = announced(&self.db.problem_rows()?);
        let body = document("test", now, alerts.site.as_deref(), None, &open).to_json();
        let results = alerts
            .webhooks
            .iter()
            .map(|webhook| {
                let result = alerts.post(webhook, "test", &body);
                eprintln!(
                    "admin {admin} sent a test alert to the webhook at {}: {}",
                    webhook.host,
                    result.as_ref().map_or_else(|e| e.as_str(), |()| "taken")
                );
                Value::object([
                    ("host", Value::from(webhook.host.as_str())),
                    ("delivered", Value::Bool(result.is_ok())),
                    ("error", Value::from(result.err().unwrap_or_default())),
                ])
            })
            .collect();
        Ok(json_ok(Value::object([(
            "webhooks",
            Value::Array(results),
        )])))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TIMING: Timing = Timing {
        after: 60,
        clear_after: 60,
        remind: 3600,
    };

    fn wrong(key: &str, text: &str) -> Problem {
        Problem {
            key: key.to_string(),
            about: "worker".to_string(),
            worker_id: Some(7),
            text: text.to_string(),
        }
    }

    /// Applies changes to rows as the database would.
    fn apply(now: i64, rows: &mut Vec<ProblemRow>, changes: &AlertChanges) {
        for (key, about, worker_id, text) in &changes.seen {
            match rows.iter_mut().find(|row| &row.key == key) {
                Some(row) => {
                    row.text = text.clone();
                    row.last_seen = now;
                }
                None => rows.push(ProblemRow {
                    key: key.clone(),
                    about: about.clone(),
                    worker_id: *worker_id,
                    text: text.clone(),
                    first_seen: now,
                    last_seen: now,
                    announced_at: None,
                    reminded_at: None,
                }),
            }
        }
        rows.retain(|row| !changes.gone.contains(&row.key));
        for row in rows.iter_mut() {
            if changes.announced.contains(&row.key) {
                row.announced_at = Some(now);
            }
            if changes.reminded.contains(&row.key) {
                row.reminded_at = Some(now);
            }
        }
    }

    /// Looks at the problems at each time in turn and returns the events
    /// queued, as `time event key`.
    fn run(looks: &[(i64, &[Problem])]) -> Vec<String> {
        let mut rows = Vec::new();
        let mut told = Vec::new();
        for (now, current) in looks {
            let changes = decide(
                *now,
                &rows,
                current,
                TIMING,
                &["hook"],
                Some("https://site"),
            );
            for (webhook, body) in &changes.messages {
                assert_eq!(webhook, "hook");
                let body = ci_json::parse(body).unwrap();
                told.push(format!(
                    "{now} {} {}",
                    body.get("event").unwrap().as_str().unwrap(),
                    body.get("problem")
                        .unwrap()
                        .get("id")
                        .unwrap()
                        .as_str()
                        .unwrap()
                ));
            }
            apply(*now, &mut rows, &changes);
        }
        told
    }

    #[test]
    fn a_problem_is_announced_once_it_has_stood_and_cleared_once_it_has_gone() {
        let disk = [wrong("worker/a/disk:/work", "the disk is 98% full")];
        assert_eq!(
            run(&[
                (0, &disk),
                (30, &disk),
                (59, &disk),
                (60, &disk),
                (90, &disk),
                // Last seen at 90: gone for a minute at 150.
                (100, &[]),
                (149, &[]),
                (150, &[]),
                (200, &[]),
            ]),
            [
                "60 appeared worker/a/disk:/work",
                "150 cleared worker/a/disk:/work"
            ]
        );
    }

    #[test]
    fn a_problem_that_comes_and_goes_within_the_delay_says_nothing() {
        let disk = [wrong("k", "full")];
        assert!(run(&[(0, &disk), (30, &disk), (40, &[]), (100, &[]), (200, &[])]).is_empty());
        // One that goes for a moment and comes back is still one problem.
        assert_eq!(
            run(&[
                (0, &disk),
                (61, &disk),
                (70, &[]),
                (100, &disk),
                (200, &disk)
            ]),
            ["61 appeared k"]
        );
    }

    #[test]
    fn a_problem_that_stands_is_announced_again_at_the_interval() {
        let disk = [wrong("k", "full")];
        assert_eq!(
            run(&[
                (0, &disk),
                (60, &disk),
                (3000, &disk),
                (3660, &disk),
                (7000, &disk),
                (7260, &disk)
            ]),
            ["60 appeared k", "3660 reminder k", "7260 reminder k"]
        );
    }

    #[test]
    fn a_message_says_what_happened_and_what_else_stands() {
        let mut rows = Vec::new();
        let first = [wrong("a", "first, 95% full")];
        let both = [wrong("a", "first, 96% full"), wrong("b", "second")];
        for (now, current) in [(0, &first[..]), (60, &first[..]), (100, &both[..])] {
            let changes = decide(now, &rows, current, TIMING, &["hook"], None);
            apply(now, &mut rows, &changes);
        }
        let changes = decide(
            160,
            &rows,
            &both,
            TIMING,
            &["one", "two"],
            Some("https://site.example"),
        );
        assert_eq!(changes.announced, ["b"]);
        assert_eq!(changes.messages.len(), 2);
        assert_eq!(changes.messages[0].0, "one");
        assert_eq!(
            changes.messages[0].1,
            concat!(
                r#"{"version":1,"event":"appeared","at":"1970-01-01T00:02:40Z","site":"https://site.example","#,
                r#""problem":{"id":"b","about":"worker","worker_id":7,"text":"second","since":"1970-01-01T00:01:40Z"},"#,
                r#""open":[{"id":"a","about":"worker","worker_id":7,"text":"first, 96% full","since":"1970-01-01T00:00:00Z"},"#,
                r#"{"id":"b","about":"worker","worker_id":7,"text":"second","since":"1970-01-01T00:01:40Z"}]}"#
            )
        );
        // The number of the message goes in when it is sent.
        let (event, body) = numbered(&AlertMessage {
            id: 41,
            webhook: "one".to_string(),
            body: changes.messages[0].1.clone(),
            created_at: 160,
            next_try_at: 160,
            tries: 0,
            error: String::new(),
        });
        assert_eq!(event, "appeared");
        assert!(
            body.starts_with(r#"{"version":1,"id":41,"event":"appeared","#),
            "{body}"
        );
    }

    #[test]
    fn a_webhook_is_not_told_of_its_own_trouble() {
        let trouble = [wrong("webhook/one", "does not take messages")];
        let mut rows = Vec::new();
        let changes = decide(0, &rows, &trouble, TIMING, &["one", "two"], None);
        apply(0, &mut rows, &changes);
        let changes = decide(60, &rows, &trouble, TIMING, &["one", "two"], None);
        assert_eq!(changes.announced, ["webhook/one"]);
        let to: Vec<&str> = changes.messages.iter().map(|(w, _)| w.as_str()).collect();
        assert_eq!(to, ["two"]);
    }

    #[test]
    fn nothing_wrong_changes_nothing() {
        assert_eq!(
            decide(5, &[], &[], TIMING, &["hook"], None),
            AlertChanges::default()
        );
    }
}
