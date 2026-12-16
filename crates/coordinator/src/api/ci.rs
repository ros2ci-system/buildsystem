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

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use ci_http::server::{Request, Response};
use ci_json::Value;
use ci_protocol::Outcome;

use super::control::{names, Class};
use super::reconciler::{job_with, place, Place};
use super::{did, int_field, json_ok, read_json, reject, str_field, Coordinator, Reject};
use crate::db::{AdminToken, CiChange, CiRun, JobOrigin};
use crate::forge::{depends_on, Forge, Report};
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
    /// Whether its repositories are watched: their pull requests are
    /// run without being asked for. Each is then of a forge the
    /// settings name.
    automatic: bool,
    /// The branches a pull request must be for to be run by itself:
    /// the ones the repos file is right for. Any, if none is given.
    base_branches: Vec<String>,
    platforms: Vec<Platform>,
}

#[derive(Debug, Clone)]
struct Settings {
    /// How long after its last event a change is tested. A run that a
    /// person starts does not wait.
    settle_seconds: i64,
    /// Where the site is read, for the link a forge is given to a run.
    site_url: Option<String>,
    /// The forges whose repositories are watched.
    forges: Vec<Forge>,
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
            let automatic = match definition.get("automatic") {
                None | Some(Value::Null) => false,
                Some(given) => given
                    .as_bool()
                    .ok_or_else(|| format!("{what}: \"automatic\" must be true or false"))?,
            };
            definitions.push(Definition {
                name,
                repos_file,
                repositories,
                pull_ref,
                automatic,
                base_branches: definition
                    .get("base_branches")
                    .and_then(Value::as_array)
                    .unwrap_or_default()
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::to_string)
                    .collect(),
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
        let mut forges = Vec::new();
        for forge in value
            .get("forges")
            .and_then(Value::as_array)
            .unwrap_or_default()
        {
            if forge.get("kind").and_then(Value::as_str) != Some("github") {
                return Err("a forge's \"kind\" must be \"github\"".to_string());
            }
            let web = text(forge, "web", "a forge")?;
            let api = text(forge, "api", "a forge")?;
            if !is_https(&web) || !is_https(&api) {
                return Err("a forge's \"web\" and \"api\" must be http(s) URLs".to_string());
            }
            // The credential is a file's name, never the secret itself.
            let token_file = PathBuf::from(text(forge, "token_file", "a forge")?);
            if !token_file.is_absolute() {
                return Err("a forge's \"token_file\" must be a whole path".to_string());
            }
            let poll_seconds = match forge.get("poll_seconds") {
                None | Some(Value::Null) => 60,
                Some(given) => given
                    .as_i64()
                    .filter(|seconds| (1..=86_400).contains(seconds))
                    .ok_or("a forge's \"poll_seconds\" must be from 1 to 86400")?,
            };
            forges.push(Forge {
                web,
                api,
                token_file,
                poll_seconds,
            });
        }
        let site_url = match value.get("site_url") {
            None | Some(Value::Null) => None,
            Some(given) => Some(
                given
                    .as_str()
                    .filter(|url| is_https(url))
                    .ok_or("\"site_url\" must be an http(s) URL")?
                    .to_string(),
            ),
        };
        let settings = Settings {
            settle_seconds,
            site_url,
            forges,
            definitions,
        };
        for definition in settings.definitions.iter().filter(|d| d.automatic) {
            if let Some(alone) = definition
                .repositories
                .iter()
                .find(|url| settings.forge_of(url).is_none())
            {
                return Err(format!(
                    "definition {}: {alone} is of no forge in \"forges\", and an automatic \
                     definition's repositories are watched through one",
                    definition.name
                ));
            }
        }
        Ok(settings)
    }

    /// The forge a repository is of, if the settings name it.
    fn forge_of(&self, repository: &str) -> Option<&Forge> {
        self.forges
            .iter()
            .find(|forge| forge.repository_path(repository).is_some())
    }

    /// The automatic definition a repository is watched for, with the
    /// address the definition gives it.
    fn watched(&self, repository: &str) -> Option<(&Definition, &str)> {
        let key = repository_key(repository);
        self.definitions
            .iter()
            .filter(|definition| definition.automatic)
            .find_map(|definition| {
                definition
                    .repositories
                    .iter()
                    .find(|known| repository_key(known) == key)
                    .map(|known| (definition, known.as_str()))
            })
    }
}

/// A change as it is shown, without its runs.
fn change_json(change: &CiChange) -> Vec<(&'static str, Value)> {
    vec![
        ("id", Value::Int(change.id)),
        ("repository", Value::from(change.repository.as_str())),
        ("ref", Value::from(change.git_ref.as_str())),
        ("pull", change.number.map_or(Value::Null, Value::Int)),
        ("head", Value::from(change.head.as_str())),
        ("base", Value::from(change.base.as_str())),
        ("title", Value::from(change.title.as_str())),
        ("author", Value::from(change.author.as_str())),
        ("url", Value::from(change.url.as_str())),
        ("state", Value::from(change.state.as_str())),
        ("draft", Value::Bool(change.draft)),
        // Whether a forge adapter found it, so that it is run by itself.
        ("watched", Value::Bool(change.watched)),
        // Whether something happened to it that is still to be tested.
        ("waiting", Value::Bool(change.dirty)),
        // Why it is not run, or nothing.
        ("blocked", Value::from(change.blocked.as_str())),
    ]
}

/// One member of a run that is about to be queued.
struct Member {
    change: i64,
    repository: String,
    git_ref: String,
    head: String,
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
            members.push(Member {
                change: id,
                repository: change.repository.clone(),
                git_ref: change.git_ref.clone(),
                head,
            });
        }
        self.queue_ci_members(
            definition,
            &members,
            &[],
            reason,
            &caller.name,
            Some(caller.id),
            rerun_of,
        )
    }

    /// Records a run of changes at the commits given and queues a job
    /// for each platform. `reports` names the members whose pull
    /// requests are told how the run stands.
    #[allow(clippy::too_many_arguments)]
    fn queue_ci_members(
        &self,
        definition: &Definition,
        members: &[Member],
        reports: &[i64],
        reason: &str,
        requested_by: &str,
        token: Option<i64>,
        rerun_of: Option<i64>,
    ) -> Result<i64, Reject> {
        let changes: Vec<Value> = members
            .iter()
            .map(|member| {
                Value::object([
                    ("url", Value::from(member.repository.as_str())),
                    ("ref", Value::from(member.git_ref.as_str())),
                    ("commit", Value::from(member.head.as_str())),
                ])
            })
            .collect();
        let recorded: Vec<(i64, String, bool)> = members
            .iter()
            .map(|member| {
                (
                    member.change,
                    member.head.clone(),
                    reports.contains(&member.change),
                )
            })
            .collect();
        let run = self.db.create_ci_run(
            &definition.name,
            reason,
            requested_by,
            token,
            rerun_of,
            &recorded,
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
                    submitted_by: token,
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
            .map(|(change, _, _)| Named {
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
            .map(|(change, head, reports)| {
                Value::object([
                    ("change", Value::Int(change.id)),
                    ("repository", Value::from(change.repository)),
                    ("ref", Value::from(change.git_ref)),
                    ("pull", change.number.map_or(Value::Null, Value::Int)),
                    ("commit", Value::from(head)),
                    // Whether the run's result is said on this member's
                    // pull request.
                    ("reports", Value::Bool(reports)),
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
        let mut document = change_json(&change);
        document.push(("runs", Value::Array(runs)));
        Ok(json_ok(Value::object(document)))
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
        // And every open pull request an adapter found, run or not.
        changes.extend(
            self.db
                .watched_ci_changes(0)
                .map_err(err)?
                .iter()
                .map(|change| change.id),
        );
        for change in changes {
            let Some(change) = self.db.ci_change(change).map_err(err)? else {
                continue;
            };
            let mut of_change = Vec::new();
            for run in self.db.ci_runs_of_change(change.id, 50).map_err(err)? {
                of_change.push(self.ci_run_json(run.id).map_err(message)?);
            }
            documents.push((format!("data/ci/changes/{}.json", change.id), {
                let mut document = change_json(&change);
                document.push(("runs", Value::Array(of_change)));
                Value::object(document)
            }));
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
        // The open pull requests the adapters found, and the
        // repositories they are found in.
        let open = self
            .db
            .watched_ci_changes(0)
            .map_err(err)?
            .iter()
            .map(|change| Value::object(change_json(change)))
            .collect();
        let watched = self
            .db
            .ci_watched()
            .map_err(err)?
            .into_iter()
            .map(|(repository, polled_at, trouble)| {
                Value::object([
                    ("repository", Value::from(repository)),
                    ("looked_at", polled_at.map_or(Value::Null, Value::from)),
                    ("trouble", Value::from(trouble)),
                ])
            })
            .collect();
        documents.push((
            "data/ci.json".to_string(),
            Value::object([
                ("definitions", Value::Array(definitions)),
                ("watched", Value::Array(watched)),
                ("changes", Value::Array(open)),
                ("runs", Value::Array(runs)),
            ]),
        ));
        Ok(documents)
    }

    /// One step of CI, called every few seconds: the watched
    /// repositories are looked at, the changes that are due are run, a
    /// run whose jobs are all over is ended, and what is new is said on
    /// the forges.
    pub fn ci_step(&self) -> Result<(), String> {
        let err = |e: ci_postgres::Error| e.to_string();
        let settings = match self.db.ci_settings().map_err(err)? {
            Some(stored) => Some(
                ci_json::parse(&stored)
                    .map_err(|e| e.to_string())
                    .and_then(|value| Settings::parse(&value))?,
            ),
            None => None,
        };
        let mut trouble = Vec::new();
        if let Some(settings) = &settings {
            trouble.extend(self.ci_watch(settings).err());
            trouble.extend(self.ci_schedule(settings).err());
        }
        // A run has passed if every job succeeded, and failed otherwise.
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
        if let Some(settings) = &settings {
            trouble.extend(self.ci_report(settings).err());
        }
        match trouble.is_empty() {
            true => Ok(()),
            false => Err(trouble.join("; ")),
        }
    }

    /// Looks at each watched repository whose time has come: records
    /// its open pull requests as its forge describes them, and marks
    /// the ones something happened to.
    fn ci_watch(&self, settings: &Settings) -> Result<(), String> {
        let err = |e: ci_postgres::Error| e.to_string();
        for definition in settings.definitions.iter().filter(|d| d.automatic) {
            for repository in &definition.repositories {
                let Some(forge) = settings.forge_of(repository) else {
                    continue;
                };
                if !self
                    .db
                    .ci_watch_due(repository, forge.poll_seconds)
                    .map_err(err)?
                {
                    continue;
                }
                let listed = self.ci_watch_repository(settings, definition, forge, repository);
                // The same trouble is said once, and so is its end.
                let said = listed.as_ref().err().cloned().unwrap_or_default();
                if self
                    .db
                    .set_ci_watch_trouble(repository, &said)
                    .map_err(err)?
                {
                    match said.is_empty() {
                        true => eprintln!("ci: {repository} is watched again"),
                        false => eprintln!("ci: watching {repository}: {said}"),
                    }
                }
            }
        }
        Ok(())
    }

    fn ci_watch_repository(
        &self,
        settings: &Settings,
        definition: &Definition,
        forge: &Forge,
        repository: &str,
    ) -> Result<(), String> {
        let err = |e: ci_postgres::Error| e.to_string();
        let pulls = forge.open_pulls(&self.forges, repository)?;
        let known: Vec<CiChange> = self
            .db
            .watched_ci_changes(0)
            .map_err(err)?
            .into_iter()
            .filter(|change| change.repository == repository)
            .collect();
        let links = |description: &str| depends_on(description, &forge.web, repository).0;
        // The changes whose group may have changed, by what names them.
        let mut touched = Vec::new();
        for pull in &pulls {
            let before = known
                .iter()
                .find(|change| change.number == Some(pull.number));
            // A pull request for a branch the workspace is not of is
            // not run; one that was moved to such a branch is as closed.
            let wanted = definition.base_branches.is_empty()
                || definition.base_branches.contains(&pull.base);
            if !wanted && before.is_none() {
                continue;
            }
            let mut pull = pull.clone();
            if !wanted {
                pull.state = "closed".to_string();
            }
            let relinked =
                before.is_some_and(|b| links(&b.description) != links(&pull.description));
            // A draft is not run. It is from the moment it is ready.
            let event = wanted
                && !pull.draft
                && match before {
                    None => true,
                    Some(before) => before.head != pull.head || before.draft || relinked,
                };
            let git_ref = definition
                .pull_ref
                .replace("{number}", &pull.number.to_string());
            self.db
                .save_watched_ci_change(repository, &git_ref, &definition.name, &pull, event)
                .map_err(err)?;
            if relinked {
                // What it named before is no longer tested with it.
                let before = before.map_or(Vec::new(), |b| links(&b.description));
                touched.extend(before);
            }
            if !wanted || (pull.draft && before.is_some_and(|b| !b.draft)) {
                touched.push(crate::forge::Named {
                    repository: repository.to_string(),
                    number: pull.number,
                });
            }
        }
        // One that is no longer listed was merged or closed.
        for gone in known
            .iter()
            .filter(|change| !pulls.iter().any(|pull| Some(pull.number) == change.number))
        {
            let Some(number) = gone.number else { continue };
            let mut now = forge
                .pull(&self.forges, repository, number)?
                .unwrap_or_else(|| crate::forge::Pull {
                    number,
                    head: gone.head.clone(),
                    base: gone.base.clone(),
                    title: gone.title.clone(),
                    author: gone.author.clone(),
                    description: gone.description.clone(),
                    url: gone.url.clone(),
                    draft: false,
                    state: "closed".to_string(),
                });
            if now.state == "open" {
                // Listed again by the next look.
                continue;
            }
            now.head = gone.head.clone();
            self.db
                .save_watched_ci_change(repository, &gone.git_ref, &definition.name, &now, false)
                .map_err(err)?;
            touched.push(crate::forge::Named {
                repository: repository.to_string(),
                number,
            });
        }
        // Whatever names one of these, or is named by what changed its
        // links, is looked at again.
        if !touched.is_empty() {
            let keys: BTreeSet<(String, i64)> = touched
                .iter()
                .map(|named| (repository_key(&named.repository), named.number))
                .collect();
            let mut again = Vec::new();
            for change in self.db.watched_ci_changes(0).map_err(err)? {
                let Some(of) = settings.forge_of(&change.repository) else {
                    continue;
                };
                let own = change
                    .number
                    .is_some_and(|n| keys.contains(&(repository_key(&change.repository), n)));
                let names = depends_on(&change.description, &of.web, &change.repository)
                    .0
                    .iter()
                    .any(|named| keys.contains(&(repository_key(&named.repository), named.number)));
                if (own || names) && !change.draft {
                    again.push(change.id);
                }
            }
            self.db.touch_ci_changes(&again).map_err(err)?;
        }
        Ok(())
    }

    /// Runs the changes that are due: the groups something happened to,
    /// once the settling time has passed since the last thing that did.
    fn ci_schedule(&self, settings: &Settings) -> Result<(), String> {
        let err = |e: ci_postgres::Error| e.to_string();
        let changes: Vec<CiChange> = self
            .db
            .watched_ci_changes(settings.settle_seconds)
            .map_err(err)?
            .into_iter()
            .filter(|change| !change.draft)
            .collect();
        if !changes.iter().any(|change| change.dirty) {
            return Ok(());
        }
        let key = |change: &CiChange| {
            (
                repository_key(&change.repository),
                change.number.unwrap_or(0),
            )
        };
        let index: BTreeMap<(String, i64), usize> = changes
            .iter()
            .enumerate()
            .map(|(at, change)| (key(change), at))
            .collect();
        // What each change names: the ones among these, and what stands
        // in the way of a run.
        let mut named: Vec<Vec<usize>> = Vec::new();
        let mut problems: Vec<Option<String>> = Vec::new();
        for change in &changes {
            let mut targets = Vec::new();
            let mut problem = None;
            if let Some(forge) = settings.forge_of(&change.repository) {
                let (links, unread) =
                    depends_on(&change.description, &forge.web, &change.repository);
                if let Some(line) = unread.first() {
                    problem = Some(format!("the line {line:?} names nothing that can be read"));
                }
                for link in links {
                    let name = format!(
                        "{}#{}",
                        forge.repository_path(&link.repository).unwrap_or_default(),
                        link.number
                    );
                    let at = (repository_key(&link.repository), link.number);
                    if at == key(change) {
                        continue;
                    }
                    if let Some(target) = index.get(&at) {
                        targets.push(*target);
                        continue;
                    }
                    // Not an open pull request that is ready: why not.
                    let state = match settings.watched(&link.repository) {
                        None => Some(format!("it names {name}, which CI does not watch")),
                        Some((definition, address)) => {
                            let git_ref = definition
                                .pull_ref
                                .replace("{number}", &link.number.to_string());
                            match self.db.ci_change_at(address, &git_ref).map_err(err)? {
                                // What it brought is in the base branch.
                                Some(target) if target.state == "merged" => None,
                                Some(target) if target.state == "closed" => Some(format!(
                                    "it names {name}, which was closed without being merged"
                                )),
                                Some(target) if target.draft => {
                                    Some(format!("it names {name}, which is a draft"))
                                }
                                _ => Some(format!(
                                    "it names {name}, which is not an open pull request"
                                )),
                            }
                        }
                    };
                    problem = problem.or(state);
                }
            }
            named.push(targets);
            problems.push(problem);
        }
        // A link is two-way when it is accepted: here, when both changes
        // have one author. The changes joined by such links are a group.
        let mut group: Vec<usize> = (0..changes.len()).collect();
        fn root(group: &mut [usize], mut at: usize) -> usize {
            while group[at] != at {
                group[at] = group[group[at]];
                at = group[at];
            }
            at
        }
        let accepted = |from: usize, to: usize| {
            !changes[from].author.is_empty() && changes[from].author == changes[to].author
        };
        for (from, targets) in named.iter().enumerate() {
            for to in targets {
                if accepted(from, *to) {
                    let (a, b) = (root(&mut group, from), root(&mut group, *to));
                    group[a.max(b)] = a.min(b);
                }
            }
        }
        let roots: Vec<usize> = (0..changes.len()).map(|at| root(&mut group, at)).collect();
        let members_of = |of: usize| -> Vec<usize> {
            (0..changes.len()).filter(|at| roots[*at] == of).collect()
        };
        for of in roots.iter().copied().collect::<BTreeSet<usize>>() {
            let members = members_of(of);
            if !members.iter().any(|at| changes[*at].dirty)
                || !members.iter().all(|at| changes[*at].settled)
            {
                continue;
            }
            let ids: Vec<i64> = members.iter().map(|at| changes[*at].id).collect();
            // A link that is not accepted is one-way: what it names, and
            // that one's group, are tested with these and not reported on.
            let mut with: BTreeSet<usize> = BTreeSet::new();
            for at in &members {
                for to in &named[*at] {
                    if roots[*to] != of {
                        with.extend(members_of(roots[*to]));
                    }
                }
            }
            let all: Vec<usize> = members.iter().copied().chain(with).collect();
            let mut problem = members.iter().find_map(|at| problems[*at].clone());
            if all.len() > MAX_MEMBERS {
                problem =
                    problem.or_else(|| Some(format!("more than {MAX_MEMBERS} changes are linked")));
            }
            let definition = &changes[members[0]].definition;
            if all.iter().any(|at| &changes[*at].definition != definition) {
                problem = problem.or_else(|| Some("its links cross CI definitions".to_string()));
            }
            let mut repositories = BTreeSet::new();
            if !all
                .iter()
                .all(|at| repositories.insert(repository_key(&changes[*at].repository)))
            {
                problem = problem
                    .or_else(|| Some("two linked changes are of one repository".to_string()));
            }
            let definition = settings
                .definitions
                .iter()
                .find(|known| &known.name == definition);
            if definition.is_none() {
                problem = problem.or_else(|| Some("its CI definition is gone".to_string()));
            }
            // The members, each at its commit, and which are reported
            // on: a run of exactly this was queued already if every
            // member says so, and something happening that leaves it the
            // same, such as a link the group already had, starts nothing.
            let mut tested: Vec<String> = all
                .iter()
                .map(|at| format!("{}@{}", changes[*at].id, changes[*at].head))
                .collect();
            tested.sort();
            let tested = format!(
                "{} for {}",
                tested.join(" "),
                ids.iter().map(i64::to_string).collect::<Vec<_>>().join(" ")
            );
            if problem.is_none() && members.iter().all(|at| changes[*at].tested == tested) {
                self.db.settle_ci_changes(&ids, "", &tested).map_err(err)?;
                continue;
            }
            // What was going for these is out of date either way.
            for run in self.db.ci_runs_reporting_on(&ids).map_err(err)? {
                self.db.silence_ci_run(run).map_err(err)?;
                if self.db.finish_ci_run(run, "cancelled").map_err(err)? {
                    self.cancel_ci_run_jobs(run)
                        .map_err(|Reject(_, message)| message)?;
                    eprintln!("ci: run {run} is out of date and was cancelled");
                }
            }
            let (Some(definition), None) = (definition, &problem) else {
                let problem = problem.unwrap_or_default();
                self.db.settle_ci_changes(&ids, &problem, "").map_err(err)?;
                continue;
            };
            let queued: Vec<Member> = all
                .iter()
                .map(|at| Member {
                    change: changes[*at].id,
                    repository: changes[*at].repository.clone(),
                    git_ref: changes[*at].git_ref.clone(),
                    head: changes[*at].head.clone(),
                })
                .collect();
            let reason = match members.len() {
                1 => "its pull request was opened or changed".to_string(),
                n => format!("{n} linked pull requests were opened or changed"),
            };
            match self.queue_ci_members(definition, &queued, &ids, &reason, "CI", None, None) {
                Ok(run) => {
                    self.db.settle_ci_changes(&ids, "", &tested).map_err(err)?;
                    eprintln!(
                        "ci: run {run} of {}: {} change(s), reported on {}",
                        definition.name,
                        queued.len(),
                        ids.len()
                    );
                }
                Err(Reject(_, message)) => {
                    self.db
                        .settle_ci_changes(
                            &ids,
                            &format!("the run could not be queued: {message}"),
                            "",
                        )
                        .map_err(err)?;
                }
            }
        }
        Ok(())
    }

    /// Says on the forges what is new: how each run stands, on the
    /// members it reports on, and why a change is not run.
    fn ci_report(&self, settings: &Settings) -> Result<(), String> {
        let err = |e: ci_postgres::Error| e.to_string();
        let mut trouble = Vec::new();
        for (run, state, change, repository, head) in self.db.ci_reports_due().map_err(err)? {
            let Some(forge) = settings.forge_of(&repository) else {
                self.db
                    .ci_reported(run, change, Some(&state))
                    .map_err(err)?;
                continue;
            };
            let (report, text) = match state.as_str() {
                "running" => (Report::Pending, format!("Run {run} is going")),
                "passed" => (
                    Report::Passed,
                    format!("Run {run} passed on every platform"),
                ),
                "failed" => (Report::Failed, format!("Run {run} failed")),
                _ => (Report::Error, format!("Run {run} was cancelled")),
            };
            let link = settings.site_url.as_ref().map_or(String::new(), |site| {
                format!("{}/run.html?id={run}", site.trim_end_matches('/'))
            });
            match forge.report(&self.forges, &repository, &head, report, &text, &link) {
                Ok(()) => self
                    .db
                    .ci_reported(run, change, Some(&state))
                    .map_err(err)?,
                Err(message) => {
                    self.db.ci_reported(run, change, None).map_err(err)?;
                    trouble.push(format!("reporting run {run}: {message}"));
                }
            }
        }
        for change in self.db.watched_ci_changes(0).map_err(err)? {
            let said = match change.blocked.is_empty() {
                true => String::new(),
                false => format!("{} {}", change.head, change.blocked),
            };
            if change.dirty {
                // Something happened to it and its run has not started:
                // the pull request says so at once, so that it never
                // stands without a word while the settling time passes.
                let waiting = format!("{} waiting", change.head);
                if !change.draft && waiting != change.blocked_reported {
                    if let Some(forge) = settings.forge_of(&change.repository) {
                        let text = format!(
                            "Waiting: a run starts once nothing has changed for {} seconds",
                            settings.settle_seconds
                        );
                        if let Err(message) = forge.report(
                            &self.forges,
                            &change.repository,
                            &change.head,
                            Report::Pending,
                            &text,
                            "",
                        ) {
                            trouble.push(format!("reporting on change {}: {message}", change.id));
                        }
                    }
                    self.db
                        .set_ci_blocked_reported(change.id, &waiting)
                        .map_err(err)?;
                }
                continue;
            }
            if said == change.blocked_reported {
                continue;
            }
            if !said.is_empty() {
                if let Some(forge) = settings.forge_of(&change.repository) {
                    let text = format!("Not run: {}", change.blocked);
                    if let Err(message) = forge.report(
                        &self.forges,
                        &change.repository,
                        &change.head,
                        Report::Error,
                        &text,
                        "",
                    ) {
                        trouble.push(format!("reporting on change {}: {message}", change.id));
                    }
                }
            }
            // Said once, whether or not the forge took it.
            self.db
                .set_ci_blocked_reported(change.id, &said)
                .map_err(err)?;
        }
        match trouble.is_empty() {
            true => Ok(()),
            false => Err(trouble.join("; ")),
        }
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
