// Copyright 2026 The ros2ci authors
// SPDX-License-Identifier: Apache-2.0

//! CI for pull requests.
//!
//! A change is one pull request, or a branch or a commit that a person
//! named. A run is one test of a set of changes together, each at an
//! exact commit: a job for each platform of a CI definition, which
//! builds and tests a workspace with each change's commit in the place
//! of its repository's branch.
//!
//! The settings name the definitions. A definition says which
//! repositories it is for, the repos file of the workspace, and for
//! each platform where the job runs and what it is.
//!
//! A run is started by hand here: a person names the changes. Nothing
//! in this module knows a forge; a pull request is found by the git ref
//! its forge serves its head under.

use std::collections::BTreeSet;

use ci_http::server::{Request, Response};
use ci_json::Value;
use ci_protocol::Outcome;

use super::control::{names, Class};
use super::reconciler::{job_with, place, Place};
use super::{did, int_field, json_ok, read_json, reject, str_field, Coordinator, Reject};
use crate::db::{AdminToken, CiRun, JobOrigin};
use crate::gitrefs;

/// The most changes a run tests together.
const MAX_MEMBERS: usize = 10;

/// One platform a definition's runs cover.
#[derive(Debug, Clone)]
struct Platform {
    name: String,
    place: Place,
}

/// What a run does for a set of repositories.
#[derive(Debug, Clone)]
struct Definition {
    name: String,
    /// The repos file of the workspace that is built and tested.
    repos_file: String,
    /// The repositories whose changes it tests, as their https
    /// addresses.
    repositories: Vec<String>,
    /// The ref a forge serves a pull request's head under, with
    /// `{number}` for the pull request's number.
    pull_ref: String,
    platforms: Vec<Platform>,
}

#[derive(Debug, Clone)]
struct Settings {
    /// How long after its last event a change is tested. A run that a
    /// person starts does not wait.
    #[allow(dead_code)]
    settle_seconds: i64,
    definitions: Vec<Definition>,
}

/// A repository's address as it is compared: without a trailing slash
/// or `.git`, and in lower case, as forges take it.
fn repository_key(url: &str) -> String {
    url.trim_end_matches('/')
        .trim_end_matches(".git")
        .to_ascii_lowercase()
}

fn is_https(url: &str) -> bool {
    url.starts_with("https://") || url.starts_with("http://")
}

fn is_commit(text: &str) -> bool {
    text.len() == 40 && text.chars().all(|c| c.is_ascii_hexdigit())
}

impl Settings {
    fn parse(value: &Value) -> Result<Settings, String> {
        let text = |value: &Value, name: &str, what: &str| {
            value
                .get(name)
                .and_then(Value::as_str)
                .filter(|text| !text.is_empty())
                .map(str::to_string)
                .ok_or_else(|| format!("{what}: \"{name}\" is missing"))
        };
        let mut definitions = Vec::new();
        for definition in value
            .get("definitions")
            .and_then(Value::as_array)
            .unwrap_or_default()
        {
            let name = text(definition, "name", "a definition")?;
            if !super::is_label(&name) {
                return Err(format!(
                    "definition {name:?}: its name must be a short lower-case name"
                ));
            }
            let what = format!("definition {name}");
            let repos_file = text(definition, "repos_file", &what)?;
            if !is_https(&repos_file) {
                return Err(format!("{what}: \"repos_file\" must be an http(s) URL"));
            }
            let repositories: Vec<String> = definition
                .get("repositories")
                .and_then(Value::as_array)
                .unwrap_or_default()
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect();
            if repositories.is_empty() || !repositories.iter().all(|url| is_https(url)) {
                return Err(format!(
                    "{what}: \"repositories\" must list the https addresses of its repositories"
                ));
            }
            let pull_ref = match definition.get("pull_ref") {
                None | Some(Value::Null) => "refs/pull/{number}/head".to_string(),
                Some(given) => given
                    .as_str()
                    .filter(|given| given.starts_with("refs/") && given.contains("{number}"))
                    .ok_or_else(|| {
                        format!("{what}: \"pull_ref\" must be a ref name with {{number}} in it")
                    })?
                    .to_string(),
            };
            let mut platforms = Vec::new();
            for platform in definition
                .get("platforms")
                .and_then(Value::as_array)
                .unwrap_or_default()
            {
                let platform_name = text(platform, "name", &what)?;
                platforms.push(Platform {
                    place: place(platform, &format!("{what}, platform {platform_name}"))?,
                    name: platform_name,
                });
            }
            if platforms.is_empty() {
                return Err(format!("{what}: \"platforms\" must name at least one"));
            }
            let mut seen = BTreeSet::new();
            if !platforms.iter().all(|p| seen.insert(p.name.as_str())) {
                return Err(format!("{what}: two platforms have the same name"));
            }
            definitions.push(Definition {
                name,
                repos_file,
                repositories,
                pull_ref,
                platforms,
            });
        }
        if definitions.is_empty() {
            return Err("\"definitions\" must hold at least one definition".to_string());
        }
        let mut seen = BTreeSet::new();
        if !definitions.iter().all(|d| seen.insert(d.name.as_str())) {
            return Err("two definitions have the same name".to_string());
        }
        let settle_seconds = match value.get("settle_seconds") {
            None | Some(Value::Null) => 120,
            Some(given) => given
                .as_i64()
                .filter(|seconds| (0..=3600).contains(seconds))
                .ok_or("\"settle_seconds\" must be a number of seconds, at most an hour")?,
        };
        Ok(Settings {
            settle_seconds,
            definitions,
        })
    }
}

/// One change a person named for a run, before it is looked up.
struct Named {
    repository: String,
    /// The ref its head is read from, or the commit itself.
    git_ref: String,
    number: Option<i64>,
}

impl Coordinator {
    fn ci_settings(&self) -> Result<Settings, Reject> {
        let stored = self
            .db
            .ci_settings()?
            .ok_or_else(|| reject(404, "CI is not configured"))?;
        let value = ci_json::parse(&stored).map_err(|e| Reject(500, e.to_string()))?;
        Settings::parse(&value).map_err(|message| Reject(500, message))
    }

    /// Takes the settings of CI: its definitions.
    pub(super) fn configure_ci(
        &self,
        admin: &str,
        request: &mut Request<'_>,
    ) -> Result<Response, Reject> {
        let body = read_json(request)?;
        let settings = Settings::parse(&body).map_err(|message| Reject(400, message))?;
        self.db.set_ci_settings(&body.to_json())?;
        did(
            admin,
            format_args!(
                "configured CI: {}",
                settings
                    .definitions
                    .iter()
                    .map(|d| format!(
                        "{} ({} repositories, {} platforms)",
                        d.name,
                        d.repositories.len(),
                        d.platforms.len()
                    ))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        );
        Ok(json_ok(Value::object([("configured", Value::Bool(true))])))
    }

    /// The definitions, as much of them as someone who starts runs needs.
    pub(super) fn ci_status(&self) -> Result<Response, Reject> {
        let settings = self.ci_settings()?;
        Ok(json_ok(Value::object([(
            "definitions",
            Value::Array(
                settings
                    .definitions
                    .iter()
                    .map(|d| {
                        Value::object([
                            ("name", Value::from(d.name.as_str())),
                            ("repos_file", Value::from(d.repos_file.as_str())),
                            ("repositories", Value::strings(&d.repositories)),
                            (
                                "platforms",
                                Value::strings(d.platforms.iter().map(|p| p.name.as_str())),
                            ),
                        ])
                    })
                    .collect(),
            ),
        )])))
    }

    /// Reads the changes a request names for a definition.
    fn named_changes(definition: &Definition, body: &Value) -> Result<Vec<Named>, Reject> {
        let given = body
            .get("changes")
            .and_then(Value::as_array)
            .filter(|changes| !changes.is_empty())
            .ok_or_else(|| reject(400, "\"changes\" must name at least one change"))?;
        if given.len() > MAX_MEMBERS {
            return Err(Reject(
                400,
                format!("a run tests at most {MAX_MEMBERS} changes together"),
            ));
        }
        let mut named = Vec::new();
        let mut seen = BTreeSet::new();
        for change in given {
            let url = str_field(change, "repository")?;
            let repository = definition
                .repositories
                .iter()
                .find(|known| repository_key(known) == repository_key(url))
                .ok_or_else(|| {
                    Reject(
                        400,
                        format!("{url} is not a repository of {}", definition.name),
                    )
                })?;
            if !seen.insert(repository_key(repository)) {
                return Err(Reject(
                    400,
                    format!("{repository} is named twice: a run takes one change of a repository"),
                ));
            }
            let has = |name: &str| change.get(name).is_some_and(|value| !value.is_null());
            let (git_ref, number) = match (has("pull"), has("branch"), has("commit")) {
                (true, false, false) => {
                    let number = int_field(change, "pull")?;
                    if number < 1 {
                        return Err(reject(400, "\"pull\" must be a pull request's number"));
                    }
                    (
                        definition.pull_ref.replace("{number}", &number.to_string()),
                        Some(number),
                    )
                }
                (false, true, false) => {
                    let branch = str_field(change, "branch")?;
                    let plain = !branch.is_empty()
                        && branch.len() <= 200
                        && !branch.contains("..")
                        && branch
                            .chars()
                            .all(|c| c.is_ascii_alphanumeric() || "-_./".contains(c));
                    if !plain {
                        return Err(reject(400, "\"branch\" is not a usable branch name"));
                    }
                    (format!("refs/heads/{branch}"), None)
                }
                (false, false, true) => {
                    let commit = str_field(change, "commit")?;
                    if !is_commit(commit) {
                        return Err(reject(400, "\"commit\" must be a whole commit id"));
                    }
                    (commit.to_ascii_lowercase(), None)
                }
                _ => {
                    return Err(reject(
                        400,
                        "a change is one of \"pull\", \"branch\" and \"commit\"",
                    ))
                }
            };
            named.push(Named {
                repository: repository.clone(),
                git_ref,
                number,
            });
        }
        Ok(named)
    }

    /// Queues a run: finds each change's commit, records the run, and
    /// queues a job for each platform.
    fn queue_ci_run(
        &self,
        definition: &Definition,
        named: &[Named],
        reason: &str,
        caller: &AdminToken,
        rerun_of: Option<i64>,
    ) -> Result<i64, Reject> {
        let mut members = Vec::new();
        let mut changes = Vec::new();
        for change in named {
            // A commit is tested as it is; a ref is asked for now.
            let head = match is_commit(&change.git_ref) {
                true => change.git_ref.clone(),
                false => gitrefs::ref_commit(&self.forges, &change.repository, &change.git_ref)
                    .map_err(|message| Reject(400, message))?,
            };
            let id = self.db.save_ci_change(
                &change.repository,
                &change.git_ref,
                change.number,
                &head,
            )?;
            changes.push(Value::object([
                ("url", Value::from(change.repository.as_str())),
                ("ref", Value::from(change.git_ref.as_str())),
                ("commit", Value::from(head.as_str())),
            ]));
            members.push((id, head));
        }
        let run = self.db.create_ci_run(
            &definition.name,
            reason,
            &caller.name,
            Some(caller.id),
            rerun_of,
            &members,
        )?;
        let inputs = Value::Array(vec![Value::object([
            ("name", Value::from("workspace.repos")),
            ("url", Value::from(definition.repos_file.as_str())),
        ])]);
        for platform in &definition.platforms {
            let description = job_with(
                &platform.place.job,
                vec![
                    ("changes", Value::Array(changes.clone())),
                    ("ci_run", Value::Int(run)),
                    ("ci_platform", Value::from(platform.name.as_str())),
                ],
                Some(inputs.clone()),
            );
            let queued = self.submit_description(
                &platform.place.pool,
                &platform.place.os,
                &platform.place.arch,
                &description,
                &JobOrigin {
                    submitted_by: Some(caller.id),
                    ..JobOrigin::default()
                },
            );
            match queued {
                Ok(job) => self.db.add_ci_run_job(run, &platform.name, job)?,
                Err(refusal) => {
                    // A run with a platform missing is no run.
                    self.cancel_ci_run_jobs(run)?;
                    self.db.finish_ci_run(run, "cancelled")?;
                    return Err(Reject(
                        refusal.0,
                        format!("platform {}: {}", platform.name, refusal.1),
                    ));
                }
            }
        }
        Ok(run)
    }

    /// Starts a run of the changes a person names.
    pub(super) fn start_ci_run(
        &self,
        caller: &AdminToken,
        class: Class,
        request: &mut Request<'_>,
    ) -> Result<Response, Reject> {
        let settings = self.ci_settings()?;
        let body = read_json(request)?;
        let name = str_field(&body, "definition")?;
        let definition = settings
            .definitions
            .iter()
            .find(|definition| definition.name == name)
            .ok_or_else(|| Reject(404, format!("there is no CI definition named {name}")))?;
        self.may_run(caller, class, definition)?;
        let named = Self::named_changes(definition, &body)?;
        let run = self.queue_ci_run(definition, &named, "asked for by hand", caller, None)?;
        did(
            &caller.name,
            format_args!(
                "started CI run {run} of {}: {} change(s) on {} platform(s)",
                definition.name,
                named.len(),
                definition.platforms.len()
            ),
        );
        Ok(Response::json(201, self.ci_run_json(run)?.to_json()))
    }

    /// A submitter starts runs of the definitions its token names, in
    /// the pools it names.
    fn may_run(
        &self,
        caller: &AdminToken,
        class: Class,
        definition: &Definition,
    ) -> Result<(), Reject> {
        if class != Class::Submitter {
            return Ok(());
        }
        if !names(&caller.templates, &definition.name) {
            return Err(reject(
                403,
                "this token may not start runs of this definition",
            ));
        }
        match definition
            .platforms
            .iter()
            .find(|platform| !names(&caller.pools, &platform.place.pool))
        {
            Some(platform) => Err(Reject(
                403,
                format!(
                    "this token may not start jobs in pool {}",
                    platform.place.pool
                ),
            )),
            None => Ok(()),
        }
    }

    /// A submitter acts on the runs it started.
    fn own_run(&self, caller: &AdminToken, class: Class, id: i64) -> Result<CiRun, Reject> {
        let run = self
            .db
            .ci_run(id)?
            .ok_or_else(|| reject(404, "no such run"))?;
        if class == Class::Submitter && run.requested_by_token != Some(caller.id) {
            return Err(reject(404, "no such run"));
        }
        Ok(run)
    }

    fn cancel_ci_run_jobs(&self, run: i64) -> Result<(), Reject> {
        for (_, job) in self.db.ci_run_jobs(run)? {
            self.db.cancel_job(job)?;
        }
        Ok(())
    }

    pub(super) fn cancel_ci_run(
        &self,
        caller: &AdminToken,
        class: Class,
        id: i64,
    ) -> Result<Response, Reject> {
        let run = self.own_run(caller, class, id)?;
        if run.state != "running" {
            return Err(Reject(409, format!("run {id} is over: it {}", run.state)));
        }
        self.db.finish_ci_run(id, "cancelled")?;
        self.cancel_ci_run_jobs(id)?;
        did(&caller.name, format_args!("cancelled CI run {id}"));
        Ok(json_ok(self.ci_run_json(id)?))
    }

    /// Runs the changes of a run again, each at the commit its pull
    /// request or branch is at now.
    pub(super) fn rerun_ci_run(
        &self,
        caller: &AdminToken,
        class: Class,
        id: i64,
    ) -> Result<Response, Reject> {
        let run = self.own_run(caller, class, id)?;
        let settings = self.ci_settings()?;
        let definition = settings
            .definitions
            .iter()
            .find(|definition| definition.name == run.definition)
            .ok_or_else(|| {
                Reject(
                    409,
                    format!(
                        "there is no CI definition named {} any more",
                        run.definition
                    ),
                )
            })?;
        self.may_run(caller, class, definition)?;
        let named: Vec<Named> = self
            .db
            .ci_run_members(id)?
            .into_iter()
            .map(|(change, _)| Named {
                repository: change.repository,
                git_ref: change.git_ref,
                number: change.number,
            })
            .collect();
        let again = self.queue_ci_run(
            definition,
            &named,
            &format!("run {id} again"),
            caller,
            Some(id),
        )?;
        did(
            &caller.name,
            format_args!("started CI run {again}: run {id} again"),
        );
        Ok(Response::json(201, self.ci_run_json(again)?.to_json()))
    }

    pub(super) fn show_ci_run(
        &self,
        caller: &AdminToken,
        class: Class,
        id: i64,
    ) -> Result<Response, Reject> {
        self.own_run(caller, class, id)?;
        Ok(json_ok(self.ci_run_json(id)?))
    }

    /// The runs, the newest first: a submitter's own, anyone else all.
    pub(super) fn list_ci_runs(
        &self,
        caller: &AdminToken,
        class: Class,
    ) -> Result<Response, Reject> {
        let mut runs = Vec::new();
        for run in self.db.ci_runs(false, 100)? {
            if class == Class::Submitter && run.requested_by_token != Some(caller.id) {
                continue;
            }
            runs.push(self.ci_run_json(run.id)?);
        }
        Ok(json_ok(Value::object([("runs", Value::Array(runs))])))
    }

    /// A run with its members and the job of each platform.
    pub(super) fn ci_run_json(&self, id: i64) -> Result<Value, Reject> {
        let run = self
            .db
            .ci_run(id)?
            .ok_or_else(|| reject(404, "no such run"))?;
        let members = self
            .db
            .ci_run_members(id)?
            .into_iter()
            .map(|(change, head)| {
                Value::object([
                    ("change", Value::Int(change.id)),
                    ("repository", Value::from(change.repository)),
                    ("ref", Value::from(change.git_ref)),
                    ("pull", change.number.map_or(Value::Null, Value::Int)),
                    ("commit", Value::from(head)),
                ])
            })
            .collect();
        let mut jobs = Vec::new();
        for (platform, job) in self.db.ci_run_jobs(id)? {
            let status = self.db.job_status(job)?;
            jobs.push(Value::object([
                ("platform", Value::from(platform)),
                ("job_id", Value::Int(job)),
                (
                    "state",
                    status
                        .as_ref()
                        .map_or(Value::Null, |job| Value::from(job.state.as_str())),
                ),
                (
                    "outcome",
                    status
                        .and_then(|job| job.outcome)
                        .map_or(Value::Null, Value::from),
                ),
            ]));
        }
        Ok(Value::object([
            ("id", Value::Int(run.id)),
            ("definition", Value::from(run.definition)),
            ("state", Value::from(run.state)),
            ("reason", Value::from(run.reason)),
            ("requested_by", Value::from(run.requested_by)),
            ("rerun_of", run.rerun_of.map_or(Value::Null, Value::Int)),
            ("created_at", Value::from(run.created_at)),
            (
                "finished_at",
                run.finished_at.map_or(Value::Null, Value::from),
            ),
            ("members", Value::Array(members)),
            ("jobs", Value::Array(jobs)),
        ]))
    }

    /// A change with the runs it was part of, the newest first.
    pub(super) fn show_ci_change(&self, id: i64) -> Result<Response, Reject> {
        let change = self
            .db
            .ci_change(id)?
            .ok_or_else(|| reject(404, "no such change"))?;
        let mut runs = Vec::new();
        for run in self.db.ci_runs_of_change(id, 50)? {
            runs.push(self.ci_run_json(run.id)?);
        }
        Ok(json_ok(Value::object([
            ("id", Value::Int(change.id)),
            ("repository", Value::from(change.repository)),
            ("ref", Value::from(change.git_ref)),
            ("pull", change.number.map_or(Value::Null, Value::Int)),
            ("head", Value::from(change.head)),
            ("title", Value::from(change.title)),
            ("author", Value::from(change.author)),
            ("url", Value::from(change.url)),
            ("state", Value::from(change.state)),
            ("runs", Value::Array(runs)),
        ])))
    }

    /// What the site shows of CI, each document with the place it is
    /// published at: an overview, a document for each of the latest
    /// runs, and one for each change they tested. Nothing when CI has no
    /// settings.
    pub(super) fn ci_documents(&self) -> Result<Vec<(String, Value)>, String> {
        let err = |e: ci_postgres::Error| e.to_string();
        let Some(stored) = self.db.ci_settings().map_err(err)? else {
            return Ok(Vec::new());
        };
        let settings = ci_json::parse(&stored)
            .map_err(|e| e.to_string())
            .and_then(|value| Settings::parse(&value))?;
        let message = |Reject(_, message)| message;
        let mut documents = Vec::new();
        let mut runs = Vec::new();
        let mut changes = BTreeSet::new();
        for run in self.db.ci_runs(false, 100).map_err(err)? {
            let document = self.ci_run_json(run.id).map_err(message)?;
            for member in document
                .get("members")
                .and_then(Value::as_array)
                .unwrap_or_default()
            {
                changes.extend(member.get("change").and_then(Value::as_i64));
            }
            documents.push((format!("data/ci/runs/{}.json", run.id), document.clone()));
            runs.push(document);
        }
        for change in changes {
            let Some(change) = self.db.ci_change(change).map_err(err)? else {
                continue;
            };
            let mut of_change = Vec::new();
            for run in self.db.ci_runs_of_change(change.id, 50).map_err(err)? {
                of_change.push(self.ci_run_json(run.id).map_err(message)?);
            }
            documents.push((
                format!("data/ci/changes/{}.json", change.id),
                Value::object([
                    ("id", Value::Int(change.id)),
                    ("repository", Value::from(change.repository)),
                    ("ref", Value::from(change.git_ref)),
                    ("pull", change.number.map_or(Value::Null, Value::Int)),
                    ("head", Value::from(change.head)),
                    ("title", Value::from(change.title)),
                    ("author", Value::from(change.author)),
                    ("url", Value::from(change.url)),
                    ("state", Value::from(change.state)),
                    ("runs", Value::Array(of_change)),
                ]),
            ));
        }
        let definitions = settings
            .definitions
            .iter()
            .map(|d| {
                Value::object([
                    ("name", Value::from(d.name.as_str())),
                    ("repos_file", Value::from(d.repos_file.as_str())),
                    ("repositories", Value::strings(&d.repositories)),
                    (
                        "platforms",
                        Value::strings(d.platforms.iter().map(|p| p.name.as_str())),
                    ),
                ])
            })
            .collect();
        documents.push((
            "data/ci.json".to_string(),
            Value::object([
                ("definitions", Value::Array(definitions)),
                ("runs", Value::Array(runs)),
            ]),
        ));
        Ok(documents)
    }

    /// One step of CI, called every few seconds: a run whose jobs are
    /// all over has passed if every one succeeded, and failed otherwise.
    pub fn ci_step(&self) -> Result<(), String> {
        let err = |e: ci_postgres::Error| e.to_string();
        for run in self.db.ci_runs(true, 1000).map_err(err)? {
            let mut over = true;
            let mut passed = true;
            for (_, job) in self.db.ci_run_jobs(run.id).map_err(err)? {
                match self.db.job_status(job).map_err(err)? {
                    Some(status) if status.state == "finished" => {
                        passed &= status.outcome.as_deref() == Some(Outcome::Success.as_str());
                    }
                    Some(_) => over = false,
                    None => passed = false,
                }
            }
            if over {
                let state = match passed {
                    true => "passed",
                    false => "failed",
                };
                if self.db.finish_ci_run(run.id, state).map_err(err)? {
                    eprintln!("ci: run {} of {} {state}", run.id, run.definition);
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn settings(text: &str) -> Result<Settings, String> {
        Settings::parse(&ci_json::parse(text).unwrap())
    }

    const PLATFORM: &str = r#"{"name": "ubuntu", "pool": "pull-request", "os": "linux",
        "arch": "amd64", "job": {"image": "registry.example/ci", "command": ["run"]}}"#;

    #[test]
    fn settings_are_checked() {
        let good = format!(
            r#"{{"definitions": [{{"name": "core", "repos_file": "https://example.invalid/core.repos",
                "repositories": ["https://example.invalid/o/a"], "platforms": [{PLATFORM}]}}]}}"#
        );
        let parsed = settings(&good).unwrap();
        assert_eq!(parsed.settle_seconds, 120);
        assert_eq!(parsed.definitions[0].pull_ref, "refs/pull/{number}/head");
        assert_eq!(
            parsed.definitions[0].platforms[0].place.pool,
            "pull-request"
        );
        for (from, to) in [
            (r#""name": "core""#, r#""name": "Core!""#),
            (r#""https://example.invalid/core.repos""#, r#""core.repos""#),
            (r#"["https://example.invalid/o/a"]"#, "[]"),
            (PLATFORM, ""),
            (
                r#"{"definitions""#,
                r#"{"settle_seconds": -1, "definitions""#,
            ),
        ] {
            assert!(good.contains(from), "{from}");
            assert!(settings(&good.replace(from, to)).is_err(), "{to}");
        }
        assert!(settings(r#"{"definitions": []}"#).is_err());
    }

    #[test]
    fn a_change_is_a_pull_request_a_branch_or_a_commit() {
        let parsed = settings(&format!(
            r#"{{"definitions": [{{"name": "core", "repos_file": "https://example.invalid/core.repos",
                "repositories": ["https://example.invalid/o/a", "https://example.invalid/o/b.git"],
                "platforms": [{PLATFORM}]}}]}}"#
        ))
        .unwrap();
        let definition = &parsed.definitions[0];
        let named = |text: &str| {
            Coordinator::named_changes(definition, &ci_json::parse(text).unwrap())
                .map(|named| {
                    named
                        .into_iter()
                        .map(|n| format!("{} {}", n.repository, n.git_ref))
                        .collect::<Vec<_>>()
                })
                .map_err(|Reject(_, message)| message)
        };
        let commit = "a".repeat(40);
        assert_eq!(
            named(&format!(
                r#"{{"changes": [{{"repository": "https://example.invalid/o/a.git", "pull": 7}},
                    {{"repository": "https://EXAMPLE.invalid/o/b/", "commit": "{commit}"}}]}}"#
            ))
            .unwrap(),
            [
                "https://example.invalid/o/a refs/pull/7/head".to_string(),
                format!("https://example.invalid/o/b.git {commit}"),
            ]
        );
        assert_eq!(
            named(r#"{"changes": [{"repository": "https://example.invalid/o/a", "branch": "fix/it"}]}"#)
                .unwrap(),
            ["https://example.invalid/o/a refs/heads/fix/it"]
        );
        for bad in [
            r#"{"changes": []}"#,
            r#"{"changes": [{"repository": "https://example.invalid/o/c", "pull": 1}]}"#,
            r#"{"changes": [{"repository": "https://example.invalid/o/a", "pull": 1, "branch": "x"}]}"#,
            r#"{"changes": [{"repository": "https://example.invalid/o/a"}]}"#,
            r#"{"changes": [{"repository": "https://example.invalid/o/a", "pull": 0}]}"#,
            r#"{"changes": [{"repository": "https://example.invalid/o/a", "branch": "../x"}]}"#,
            r#"{"changes": [{"repository": "https://example.invalid/o/a", "commit": "abc"}]}"#,
            r#"{"changes": [{"repository": "https://example.invalid/o/a", "pull": 1},
                            {"repository": "https://example.invalid/o/a", "pull": 2}]}"#,
        ] {
            assert!(named(bad).is_err(), "{bad}");
        }
    }
}
