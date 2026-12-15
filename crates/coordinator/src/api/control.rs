// Copyright 2026 The ros2ci authors
// SPDX-License-Identifier: Apache-2.0

//! Who may do what through the admin API, and the calls that control
//! the system: job templates, running a job again, disconnecting a
//! worker and pausing a pool.
//!
//! A token has one of three classes. A **submitter** starts jobs from
//! the templates and in the pools its token names, and may see, cancel
//! and run again the jobs it started. An **operator** may also read
//! everything, cancel and run again any job, rebuild packages, drain and
//! disconnect workers, pause pools, hold testing and take the rosdistro
//! in again. An **admin** may do everything.

use ci_http::server::{Request, Response};
use ci_json::Value;

use super::{did, is_label, json_ok, read_json, reject, str_field, Coordinator, Reject};
use crate::db::{AdminToken, JobOrigin};

/// The classes of token, least first.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Class {
    Submitter,
    Operator,
    Admin,
}

impl Class {
    pub fn parse(text: &str) -> Option<Class> {
        match text {
            "submitter" => Some(Class::Submitter),
            "operator" => Some(Class::Operator),
            "admin" => Some(Class::Admin),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Class::Submitter => "submitter",
            Class::Operator => "operator",
            Class::Admin => "admin",
        }
    }

    fn article(self) -> &'static str {
        match self {
            Class::Submitter => "a submitter",
            Class::Operator => "an operator",
            Class::Admin => "an admin",
        }
    }
}

/// The least class that may make a call. A call that is not listed
/// needs an admin, so that a new call is closed until it is opened
/// here. For a submitter, the calls about a job are further limited to
/// the jobs it started, and those about templates to the ones its
/// token names; the handlers check that.
pub(super) fn needed(method: &str, segments: &[&str]) -> Class {
    let Some(rest) = segments.strip_prefix(&["admin", "v1"]) else {
        return Class::Admin;
    };
    match (method, rest) {
        ("GET", ["whoami"])
        | ("GET", ["templates"])
        | ("GET", ["templates", _])
        | ("POST", ["templates", _, "jobs"])
        | ("GET", ["jobs", _])
        | ("GET", ["jobs", _, "log"])
        | ("GET", ["jobs", _, "artifacts", ..])
        | ("POST", ["jobs", _, "cancel"])
        | ("POST", ["jobs", _, "rerun"])
        | ("GET", ["ci"])
        | ("GET", ["ci", "runs"])
        | ("POST", ["ci", "runs"])
        | ("GET", ["ci", "runs", _])
        | ("POST", ["ci", "runs", _, "cancel" | "rerun"]) => Class::Submitter,
        // The tokens are the admin's alone, even to read.
        ("GET", ["admin-tokens"]) => Class::Admin,
        ("GET", _) => Class::Operator,
        ("POST", ["workers", _, "drain" | "disconnect" | "reconnect"])
        | ("POST", ["pools", _, "pause" | "resume"])
        | ("POST", ["reconciler", "rebuild"])
        | ("POST", ["reconciler", "tools", "rebuild"])
        | ("POST", ["reconciler", "intake"])
        | ("POST", ["reconciler", "targets", _, "hold"])
        | ("POST", ["alerts", "test"]) => Class::Operator,
        _ => Class::Admin,
    }
}

/// Refuses a call that needs more than the caller's class.
pub(super) fn check(class: Class, need: Class) -> Result<(), Reject> {
    if class >= need {
        return Ok(());
    }
    Err(Reject(
        403,
        format!(
            "this call needs {} token; this is {} token",
            need.article(),
            class.article()
        ),
    ))
}

/// Whether a list from a token names this, or names everything.
pub(super) fn names(list: &[String], name: &str) -> bool {
    list.iter().any(|item| item == "*" || item == name)
}

/// Whether text is a name for a template or one of its parameters.
fn is_name(text: &str) -> bool {
    !text.is_empty()
        && text.len() <= 64
        && text
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
}

/// The longest text a parameter may be given.
const MAX_PARAMETER_TEXT: usize = 4000;

#[derive(Debug, Clone, PartialEq)]
enum Kind {
    Text,
    Bool,
    Int,
    Choice(Vec<String>),
}

#[derive(Debug, Clone, PartialEq)]
struct Parameter {
    name: String,
    description: String,
    kind: Kind,
    default: Option<Value>,
}

impl Parameter {
    /// Checks a value given for this parameter.
    fn check(&self, value: &Value) -> Result<(), String> {
        let name = &self.name;
        match (&self.kind, value) {
            (Kind::Text, Value::String(text)) => {
                if text.len() > MAX_PARAMETER_TEXT {
                    return Err(format!(
                        "parameter {name:?} is longer than {MAX_PARAMETER_TEXT} bytes"
                    ));
                }
                if text
                    .chars()
                    .any(|c| c.is_control() && c != '\n' && c != '\t')
                {
                    return Err(format!("parameter {name:?} holds a control character"));
                }
                Ok(())
            }
            (Kind::Bool, Value::Bool(_)) | (Kind::Int, Value::Int(_)) => Ok(()),
            (Kind::Choice(choices), Value::String(text)) => {
                if choices.iter().any(|choice| choice == text) {
                    Ok(())
                } else {
                    Err(format!(
                        "parameter {name:?} must be one of: {}",
                        choices.join(", ")
                    ))
                }
            }
            (Kind::Text | Kind::Choice(_), _) => Err(format!("parameter {name:?} must be text")),
            (Kind::Bool, _) => Err(format!("parameter {name:?} must be true or false")),
            (Kind::Int, _) => Err(format!("parameter {name:?} must be a whole number")),
        }
    }

    /// A value to check the template with when the parameter has no
    /// default.
    fn sample(&self) -> Value {
        match &self.kind {
            Kind::Text => Value::from(""),
            Kind::Bool => Value::Bool(false),
            Kind::Int => Value::Int(0),
            Kind::Choice(choices) => Value::from(choices[0].as_str()),
        }
    }

    fn to_json(&self) -> Value {
        let mut members = vec![
            ("name", Value::from(self.name.as_str())),
            ("description", Value::from(self.description.as_str())),
            (
                "type",
                Value::from(match self.kind {
                    Kind::Text => "text",
                    Kind::Bool => "bool",
                    Kind::Int => "int",
                    Kind::Choice(_) => "choice",
                }),
            ),
        ];
        if let Kind::Choice(choices) = &self.kind {
            members.push(("choices", Value::strings(choices)));
        }
        if let Some(default) = &self.default {
            members.push(("default", default.clone()));
        }
        Value::object(members)
    }
}

/// A named job with parameters: a job description, the platform it runs
/// on, the pools it may run in, and the parameters a person may set.
/// What is given for them is put in the job's `parameters`, which the
/// job reads as a file. Nothing else in the description can be changed
/// by whoever starts the job.
#[derive(Debug, Clone, PartialEq)]
pub struct Template {
    description: String,
    os: String,
    arch: String,
    /// The pools it may run in. The first is used when none is asked for.
    pools: Vec<String>,
    parameters: Vec<Parameter>,
    job: Value,
}

impl Template {
    pub fn parse(document: &Value) -> Result<Template, String> {
        let members = document
            .as_object()
            .ok_or("a template must be a JSON object")?;
        for (key, _) in members {
            if !["description", "os", "arch", "pools", "parameters", "job"].contains(&key.as_str())
            {
                return Err(format!("a template has no member {key:?}"));
            }
        }
        let text = |name: &str| {
            document
                .get(name)
                .and_then(Value::as_str)
                .ok_or_else(|| format!("\"{name}\" must be a string"))
        };
        let description = match document.get("description") {
            None => "",
            Some(_) => text("description")?,
        };
        if description.len() > 500 || description.chars().any(char::is_control) {
            return Err("\"description\" must be a line of text".to_string());
        }
        let (os, arch) = (text("os")?, text("arch")?);
        if !is_label(os) || !is_label(arch) {
            return Err("\"os\" and \"arch\" must be short lower-case names".to_string());
        }
        let pools: Vec<String> = document
            .get("pools")
            .and_then(Value::as_array)
            .ok_or("\"pools\" must be a list of pools")?
            .iter()
            .map(|pool| match pool.as_str() {
                Some(pool) if is_label(pool) => Ok(pool.to_string()),
                _ => Err("\"pools\" must be a list of short lower-case names".to_string()),
            })
            .collect::<Result<_, _>>()?;
        if pools.is_empty() {
            return Err("\"pools\" must name at least one pool".to_string());
        }
        let mut parameters: Vec<Parameter> = Vec::new();
        let listed = match document.get("parameters") {
            None => &[][..],
            Some(value) => value.as_array().ok_or("\"parameters\" must be a list")?,
        };
        if listed.len() > 64 {
            return Err("a template has at most 64 parameters".to_string());
        }
        for item in listed {
            let parameter = parse_parameter(item)?;
            if parameters.iter().any(|p| p.name == parameter.name) {
                return Err(format!("parameter {:?} is listed twice", parameter.name));
            }
            parameters.push(parameter);
        }
        let job = document.get("job").ok_or("\"job\" is required")?;
        if job.as_object().is_none() {
            return Err("\"job\" must be a job description".to_string());
        }
        if let Some(fixed) = job.get("parameters") {
            if fixed.as_object().is_none() {
                return Err("the \"parameters\" of the job must be an object".to_string());
            }
        }
        Ok(Template {
            description: description.to_string(),
            os: os.to_string(),
            arch: arch.to_string(),
            pools,
            parameters,
            job: job.clone(),
        })
    }

    /// The job description with these values for the parameters. A
    /// parameter that is not given takes its default; with `sample`, one
    /// with no default takes a stand-in, for checking the template.
    fn job(&self, given: &Value, sample: bool) -> Result<Value, String> {
        let given = given
            .as_object()
            .ok_or("\"parameters\" must be an object")?;
        if let Some((name, _)) = given
            .iter()
            .find(|(name, _)| !self.parameters.iter().any(|p| &p.name == name))
        {
            return Err(format!("this template has no parameter {name:?}"));
        }
        let Value::Object(mut job) = self.job.clone() else {
            return Err("\"job\" must be a job description".to_string());
        };
        let mut values: Vec<(String, Value)> = match job.iter().position(|(k, _)| k == "parameters")
        {
            Some(at) => match job.remove(at).1 {
                Value::Object(fixed) => fixed,
                _ => Vec::new(),
            },
            None => Vec::new(),
        };
        for parameter in &self.parameters {
            let value = match given.iter().find(|(name, _)| name == &parameter.name) {
                Some((_, value)) => value.clone(),
                None => match (&parameter.default, sample) {
                    (Some(default), _) => default.clone(),
                    (None, true) => parameter.sample(),
                    (None, false) => {
                        return Err(format!("parameter {:?} is required", parameter.name))
                    }
                },
            };
            parameter.check(&value)?;
            values.retain(|(name, _)| name != &parameter.name);
            values.push((parameter.name.clone(), value));
        }
        job.push(("parameters".to_string(), Value::Object(values)));
        Ok(Value::Object(job))
    }

    /// What a person who may use the template is shown of it.
    fn listing(&self, name: &str) -> Value {
        Value::object([
            ("name", Value::from(name)),
            ("description", Value::from(self.description.as_str())),
            ("os", Value::from(self.os.as_str())),
            ("arch", Value::from(self.arch.as_str())),
            ("pools", Value::strings(&self.pools)),
            (
                "parameters",
                Value::Array(self.parameters.iter().map(Parameter::to_json).collect()),
            ),
        ])
    }
}

fn parse_parameter(item: &Value) -> Result<Parameter, String> {
    let members = item.as_object().ok_or("a parameter must be an object")?;
    for (key, _) in members {
        if !["name", "description", "type", "choices", "default"].contains(&key.as_str()) {
            return Err(format!("a parameter has no member {key:?}"));
        }
    }
    let name = item
        .get("name")
        .and_then(Value::as_str)
        .filter(|name| is_name(name))
        .ok_or("the \"name\" of a parameter must be letters, digits, - and _")?;
    let description = match item.get("description") {
        None => "",
        Some(value) => value
            .as_str()
            .filter(|text| text.len() <= 500 && !text.chars().any(char::is_control))
            .ok_or_else(|| {
                format!("the description of parameter {name:?} must be a line of text")
            })?,
    };
    let kind = match item.get("type").and_then(Value::as_str).unwrap_or("text") {
        "text" => Kind::Text,
        "bool" => Kind::Bool,
        "int" => Kind::Int,
        "choice" => {
            let choices: Vec<String> = item
                .get("choices")
                .and_then(Value::as_array)
                .ok_or_else(|| format!("parameter {name:?} needs \"choices\""))?
                .iter()
                .map(|choice| {
                    choice
                        .as_str()
                        .filter(|text| text.len() <= 200 && !text.chars().any(char::is_control))
                        .map(str::to_string)
                        .ok_or_else(|| format!("the choices of parameter {name:?} must be short text"))
                })
                .collect::<Result<_, _>>()?;
            if choices.is_empty() || choices.len() > 100 {
                return Err(format!("parameter {name:?} needs 1 to 100 choices"));
            }
            Kind::Choice(choices)
        }
        other => {
            return Err(format!(
                "parameter {name:?} has the unknown type {other:?}; the types are text, bool, int and choice"
            ))
        }
    };
    if !matches!(kind, Kind::Choice(_)) && item.get("choices").is_some() {
        return Err(format!(
            "parameter {name:?} has choices but is not of type choice"
        ));
    }
    let parameter = Parameter {
        name: name.to_string(),
        description: description.to_string(),
        kind,
        default: item.get("default").cloned(),
    };
    if let Some(default) = &parameter.default {
        parameter
            .check(default)
            .map_err(|message| format!("the default of {message}"))?;
    }
    Ok(parameter)
}

impl Coordinator {
    /// Who the caller is, for a site or a program that was given a token
    /// and must know what to offer.
    pub(super) fn whoami(&self, caller: &AdminToken) -> Result<Response, Reject> {
        Ok(json_ok(token_json(caller)))
    }

    pub(super) fn list_admin_tokens(&self) -> Result<Response, Reject> {
        Ok(json_ok(Value::object([(
            "tokens",
            Value::Array(self.db.admin_tokens()?.iter().map(token_json).collect()),
        )])))
    }

    /// The newest calls that were not plain reads: who did what.
    pub(super) fn list_admin_calls(&self, query: &str) -> Result<Response, Reject> {
        let limit = query
            .split('&')
            .find_map(|pair| pair.strip_prefix("limit="))
            .and_then(|text| text.parse::<i64>().ok())
            .unwrap_or(100)
            .clamp(1, 1000);
        Ok(json_ok(Value::object([(
            "calls",
            Value::Array(
                self.db
                    .admin_calls(limit)?
                    .into_iter()
                    .map(|call| {
                        Value::object([
                            ("at", Value::from(call.at)),
                            ("token_id", Value::Int(call.token_id)),
                            ("token_name", Value::from(call.token_name)),
                            ("class", Value::from(call.class)),
                            ("method", Value::from(call.method)),
                            ("path", Value::from(call.path)),
                            ("status", Value::Int(call.status)),
                            ("action", Value::from(call.action)),
                        ])
                    })
                    .collect(),
            ),
        )])))
    }

    /// Refuses a submitter a job it did not start.
    pub(super) fn check_job_is_callers(
        &self,
        caller: &AdminToken,
        class: Class,
        job_id: i64,
    ) -> Result<(), Reject> {
        if class >= Class::Operator {
            return Ok(());
        }
        let source = self
            .db
            .job_source(job_id)?
            .ok_or_else(|| reject(404, "no such job"))?;
        if source.origin.submitted_by == Some(caller.id) {
            Ok(())
        } else {
            Err(reject(403, "this job was not started with this token"))
        }
    }

    fn stored_template(&self, name: &str) -> Result<Template, Reject> {
        let document = self
            .db
            .template(name)?
            .ok_or_else(|| reject(404, "no such template"))?;
        ci_json::parse(&document)
            .map_err(|e| e.to_string())
            .and_then(|value| Template::parse(&value))
            .map_err(|message| {
                eprintln!("error: the stored template {name:?} is unreadable: {message}");
                reject(500, "internal error")
            })
    }

    /// The templates the caller may use. An operator or admin sees all.
    pub(super) fn list_templates(
        &self,
        caller: &AdminToken,
        class: Class,
    ) -> Result<Response, Reject> {
        let mut listed = Vec::new();
        for (name, document) in self.db.templates()? {
            if class == Class::Submitter && !names(&caller.templates, &name) {
                continue;
            }
            if let Ok(template) = ci_json::parse(&document)
                .map_err(|e| e.to_string())
                .and_then(|value| Template::parse(&value))
            {
                listed.push(template.listing(&name));
            }
        }
        Ok(json_ok(Value::object([(
            "templates",
            Value::Array(listed),
        )])))
    }

    /// One template. The job it describes is shown to an operator or
    /// admin only.
    pub(super) fn show_template(
        &self,
        caller: &AdminToken,
        class: Class,
        name: &str,
    ) -> Result<Response, Reject> {
        if class == Class::Submitter && !names(&caller.templates, name) {
            return Err(reject(403, "this token may not use this template"));
        }
        let template = self.stored_template(name)?;
        let Value::Object(mut shown) = template.listing(name) else {
            return Err(reject(500, "internal error"));
        };
        if class >= Class::Operator {
            shown.push(("job".to_string(), template.job.clone()));
        }
        Ok(json_ok(Value::Object(shown)))
    }

    pub(super) fn put_template(
        &self,
        admin: &str,
        name: &str,
        request: &mut Request<'_>,
    ) -> Result<Response, Reject> {
        if !is_name(name) {
            return Err(reject(
                400,
                "the name of a template must be letters, digits, - and _",
            ));
        }
        let document = read_json(request)?;
        let template = Template::parse(&document).map_err(|m| Reject(400, m))?;
        // The job must be one that could be queued, with the defaults.
        let job = template
            .job(&Value::Object(Vec::new()), true)
            .map_err(|m| Reject(400, m))?;
        self.check_description(&job)?;
        self.db.put_template(name, &document.to_json())?;
        did(admin, format_args!("stored template {name}"));
        Ok(json_ok(template.listing(name)))
    }

    pub(super) fn delete_template(&self, admin: &str, name: &str) -> Result<Response, Reject> {
        if !self.db.delete_template(name)? {
            return Err(reject(404, "no such template"));
        }
        did(admin, format_args!("deleted template {name}"));
        Ok(json_ok(Value::object([("deleted", Value::Bool(true))])))
    }

    /// Starts a job from a template.
    pub(super) fn start_from_template(
        &self,
        caller: &AdminToken,
        class: Class,
        name: &str,
        request: &mut Request<'_>,
    ) -> Result<Response, Reject> {
        if class == Class::Submitter && !names(&caller.templates, name) {
            return Err(reject(403, "this token may not use this template"));
        }
        let template = self.stored_template(name)?;
        let body = read_json(request)?;
        let pool = match body.get("pool") {
            None | Some(Value::Null) => template.pools[0].as_str(),
            Some(_) => str_field(&body, "pool")?,
        };
        if !template.pools.iter().any(|allowed| allowed == pool) {
            return Err(Reject(
                400,
                format!("this template runs in: {}", template.pools.join(", ")),
            ));
        }
        if class == Class::Submitter && !names(&caller.pools, pool) {
            return Err(Reject(
                403,
                format!("this token may not start jobs in pool {pool}"),
            ));
        }
        let empty = Value::Object(Vec::new());
        let given = match body.get("parameters") {
            None | Some(Value::Null) => &empty,
            Some(given) => given,
        };
        let job = template.job(given, false).map_err(|m| Reject(400, m))?;
        let id = self.submit_description(
            pool,
            &template.os,
            &template.arch,
            &job,
            &JobOrigin {
                submitted_by: Some(caller.id),
                template: name.to_string(),
                ..JobOrigin::default()
            },
        )?;
        did(
            &caller.name,
            format_args!(
                "started job {id} from template {name}: pool {pool}, {}/{}",
                template.os, template.arch
            ),
        );
        Ok(Response::json(
            201,
            Value::object([("job_id", Value::Int(id))]).to_json(),
        ))
    }

    /// Queues a new job that is the same as an earlier one.
    pub(super) fn rerun_job(
        &self,
        caller: &AdminToken,
        class: Class,
        job_id: i64,
    ) -> Result<Response, Reject> {
        let source = self
            .db
            .job_source(job_id)?
            .ok_or_else(|| reject(404, "no such job"))?;
        if source.origin.by_reconciler {
            // A copy would build the package and nothing would take
            // what it built.
            return Err(reject(
                409,
                "this job belongs to the reconciler; rebuild the package instead",
            ));
        }
        if class == Class::Submitter {
            if source.origin.submitted_by != Some(caller.id) {
                return Err(reject(403, "this job was not started with this token"));
            }
            // What the token may start now decides, not what it could
            // when the job was first started.
            if !names(&caller.templates, &source.origin.template)
                || self.db.template(&source.origin.template)?.is_none()
            {
                return Err(reject(403, "this token may no longer use this template"));
            }
            if !names(&caller.pools, &source.pool) {
                return Err(Reject(
                    403,
                    format!("this token may not start jobs in pool {}", source.pool),
                ));
            }
        }
        let description = ci_json::parse(&source.description).map_err(|e| {
            eprintln!("error: job {job_id} has an unreadable description: {e}");
            reject(500, "internal error")
        })?;
        let id = self.submit_description(
            &source.pool,
            &source.os,
            &source.arch,
            &description,
            &JobOrigin {
                submitted_by: Some(caller.id),
                template: source.origin.template,
                rerun_of: Some(job_id),
                by_reconciler: false,
            },
        )?;
        did(
            &caller.name,
            format_args!("started job {id}, which runs job {job_id} again"),
        );
        Ok(Response::json(
            201,
            Value::object([("job_id", Value::Int(id))]).to_json(),
        ))
    }

    /// Cuts a worker off; see [`crate::db::Db::disconnect_worker`].
    pub(super) fn disconnect_worker(&self, admin: &str, id: &str) -> Result<Response, Reject> {
        let id = id
            .parse::<i64>()
            .map_err(|_| reject(404, "no such worker"))?;
        let job = self
            .db
            .disconnect_worker(id)?
            .ok_or_else(|| reject(404, "no such worker"))?;
        match job {
            Some(job) => did(
                admin,
                format_args!("disconnected worker {id}; job {job} goes back to the queue"),
            ),
            None => did(admin, format_args!("disconnected worker {id}")),
        }
        Ok(json_ok(Value::object([
            ("disconnected", Value::Bool(true)),
            ("job_id", job.map_or(Value::Null, Value::Int)),
        ])))
    }

    pub(super) fn reconnect_worker(&self, admin: &str, id: &str) -> Result<Response, Reject> {
        let id = id
            .parse::<i64>()
            .map_err(|_| reject(404, "no such worker"))?;
        if !self.db.reconnect_worker(id)? {
            return Err(reject(404, "no such disconnected worker"));
        }
        did(admin, format_args!("worker {id} may register again"));
        Ok(json_ok(Value::object([(
            "disconnected",
            Value::Bool(false),
        )])))
    }

    pub(super) fn list_pools(&self) -> Result<Response, Reject> {
        let paused = self.db.paused_pools()?;
        let mut pools = self.db.pools()?;
        for (pool, _, _) in &paused {
            if !pools.contains(pool) {
                pools.push(pool.clone());
            }
        }
        pools.sort();
        Ok(json_ok(Value::object([(
            "pools",
            Value::Array(
                pools
                    .into_iter()
                    .map(|pool| {
                        let pause = paused.iter().find(|(name, _, _)| name == &pool);
                        Value::object([
                            ("pool", Value::from(pool.as_str())),
                            ("paused", Value::Bool(pause.is_some())),
                            (
                                "paused_by",
                                pause.map_or(Value::Null, |(_, by, _)| Value::from(by.as_str())),
                            ),
                            (
                                "paused_at",
                                pause.map_or(Value::Null, |(_, _, at)| Value::from(at.as_str())),
                            ),
                        ])
                    })
                    .collect(),
            ),
        )])))
    }

    /// Pauses a pool, so that its workers are given no more jobs, or
    /// lets it go on. Jobs that are running are not touched.
    pub(super) fn pause_pool(
        &self,
        admin: &str,
        pool: &str,
        pause: bool,
    ) -> Result<Response, Reject> {
        if !is_label(pool) {
            return Err(reject(404, "no such pool"));
        }
        if pause {
            if self.db.pause_pool(pool, admin)? {
                did(admin, format_args!("paused pool {pool}"));
            }
        } else if self.db.resume_pool(pool)? {
            did(admin, format_args!("pool {pool} goes on"));
        }
        Ok(json_ok(Value::object([
            ("pool", Value::from(pool)),
            ("paused", Value::Bool(pause)),
        ])))
    }
}

/// The origin of an address, as a browser states it: the scheme, the
/// host in lower case, and the port unless it is the scheme's own.
pub fn origin_of(url: &str) -> Option<String> {
    let (scheme, rest) = url.split_once("://")?;
    let default = match scheme {
        "http" => ":80",
        "https" => ":443",
        _ => return None,
    };
    let authority = rest.split(['/', '?', '#']).next()?.to_ascii_lowercase();
    if authority.is_empty() || authority.contains('@') || authority.contains(char::is_whitespace) {
        return None;
    }
    let authority = authority.strip_suffix(default).unwrap_or(&authority);
    Some(format!("{scheme}://{authority}"))
}

pub(super) fn token_json(token: &AdminToken) -> Value {
    Value::object([
        ("token_id", Value::Int(token.id)),
        ("name", Value::from(token.name.as_str())),
        ("class", Value::from(token.class.as_str())),
        ("pools", Value::strings(&token.pools)),
        ("templates", Value::strings(&token.templates)),
        ("revoked", Value::Bool(token.revoked)),
        ("created_at", Value::from(token.created_at.as_str())),
    ])
}

/// Reads the lists a token for a submitter is created with.
pub(super) fn name_list(body: &Value, member: &str) -> Result<Vec<String>, Reject> {
    let Some(value) = body.get(member) else {
        return Ok(Vec::new());
    };
    value
        .as_array()
        .ok_or_else(|| Reject(400, format!("\"{member}\" must be a list of names")))?
        .iter()
        .map(|item| match item.as_str() {
            Some(name) if name == "*" || is_name(name) => Ok(name.to_string()),
            _ => Err(Reject(
                400,
                format!("\"{member}\" must be a list of names, or * for all"),
            )),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn all_calls() -> Vec<(&'static str, &'static str, Class)> {
        use Class::{Admin, Operator, Submitter};
        vec![
            ("GET", "whoami", Submitter),
            ("GET", "templates", Submitter),
            ("GET", "templates/ci", Submitter),
            ("POST", "templates/ci/jobs", Submitter),
            ("GET", "jobs/7", Submitter),
            ("GET", "jobs/7/log", Submitter),
            ("GET", "jobs/7/artifacts/a/b.txt", Submitter),
            ("POST", "jobs/7/cancel", Submitter),
            ("POST", "jobs/7/rerun", Submitter),
            ("GET", "workers", Operator),
            ("GET", "pools", Operator),
            ("GET", "alerts", Operator),
            ("GET", "calls", Operator),
            ("GET", "files", Operator),
            ("GET", "reconciler", Operator),
            ("GET", "archive/rolling", Operator),
            ("GET", "repositories/main", Operator),
            ("GET", "repositories/main/stages/testing", Operator),
            ("GET", "promotions/stages/main", Operator),
            ("GET", "promotions/3", Operator),
            ("POST", "workers/3/drain", Operator),
            ("POST", "workers/3/disconnect", Operator),
            ("POST", "workers/3/reconnect", Operator),
            ("POST", "pools/default/pause", Operator),
            ("POST", "pools/default/resume", Operator),
            ("POST", "reconciler/rebuild", Operator),
            ("POST", "reconciler/intake", Operator),
            ("POST", "reconciler/targets/noble/hold", Operator),
            ("POST", "alerts/test", Operator),
            ("GET", "admin-tokens", Admin),
            ("POST", "admin-tokens", Admin),
            ("POST", "admin-tokens/2/revoke", Admin),
            ("POST", "worker-tokens", Admin),
            ("POST", "worker-tokens/2/revoke", Admin),
            ("PUT", "templates/ci", Admin),
            ("DELETE", "templates/ci", Admin),
            ("PUT", "files/context.tar", Admin),
            ("DELETE", "files/context.tar", Admin),
            ("POST", "jobs", Admin),
            ("PUT", "reconciler", Admin),
            ("POST", "archive", Admin),
            ("POST", "repositories", Admin),
            ("POST", "repositories/main/revisions", Admin),
            ("POST", "repositories/main/publish", Admin),
            ("POST", "promotions", Admin),
            ("POST", "something/new", Admin),
            ("DELETE", "jobs/7", Admin),
        ]
    }

    #[test]
    fn each_call_needs_the_class_it_is_listed_under() {
        for (method, path, need) in all_calls() {
            let full = format!("admin/v1/{path}");
            let segments: Vec<&str> = full.split('/').collect();
            assert_eq!(needed(method, &segments), need, "{method} {path}");
        }
        assert_eq!(needed("GET", &["elsewhere"]), Class::Admin);
    }

    #[test]
    fn a_class_is_refused_what_needs_more() {
        assert!(check(Class::Admin, Class::Admin).is_ok());
        assert!(check(Class::Operator, Class::Submitter).is_ok());
        let Err(Reject(status, message)) = check(Class::Submitter, Class::Operator) else {
            panic!("a submitter was let through");
        };
        assert_eq!(status, 403);
        assert_eq!(
            message,
            "this call needs an operator token; this is a submitter token"
        );
        assert!(check(Class::Operator, Class::Admin).is_err());
        assert_eq!(Class::parse("operator"), Some(Class::Operator));
        assert_eq!(Class::parse("root"), None);
    }

    fn template() -> Template {
        let document = ci_json::parse(
            r#"{
                "description": "CI on Linux",
                "os": "linux", "arch": "amd64",
                "pools": ["ci", "ci-big"],
                "parameters": [
                    {"name": "branch", "description": "The branch to test"},
                    {"name": "build_type", "type": "choice",
                     "choices": ["Debug", "Release"], "default": "Release"},
                    {"name": "coverage", "type": "bool", "default": false},
                    {"name": "retest", "type": "int", "default": 0}
                ],
                "job": {
                    "image": "docker.io/library/ubuntu:24.04",
                    "command": ["/bin/run"],
                    "parameters": {"fixed": "kept", "coverage": true}
                }
            }"#,
        )
        .unwrap();
        Template::parse(&document).unwrap()
    }

    fn given(text: &str) -> Value {
        ci_json::parse(text).unwrap()
    }

    #[test]
    fn a_template_puts_what_is_given_in_the_parameters_of_the_job() {
        let job = template()
            .job(
                &given(r#"{"branch": "feature/x", "coverage": true}"#),
                false,
            )
            .unwrap();
        assert_eq!(
            job.to_json(),
            concat!(
                r#"{"image":"docker.io/library/ubuntu:24.04","command":["/bin/run"],"#,
                r#""parameters":{"fixed":"kept","branch":"feature/x","build_type":"Release","#,
                r#""coverage":true,"retest":0}}"#
            )
        );
    }

    #[test]
    fn a_template_refuses_what_it_does_not_list() {
        let template = template();
        let error = |text: &str| template.job(&given(text), false).unwrap_err();
        assert_eq!(error("{}"), "parameter \"branch\" is required");
        assert_eq!(
            error(r#"{"branch": "x", "image": "evil"}"#),
            "this template has no parameter \"image\""
        );
        assert_eq!(
            error(r#"{"branch": "x", "build_type": "Fast"}"#),
            "parameter \"build_type\" must be one of: Debug, Release"
        );
        assert_eq!(
            error(r#"{"branch": 3}"#),
            "parameter \"branch\" must be text"
        );
        assert_eq!(
            error(r#"{"branch": "x", "coverage": "yes"}"#),
            "parameter \"coverage\" must be true or false"
        );
        assert_eq!(
            error(r#"{"branch": "x", "retest": "1"}"#),
            "parameter \"retest\" must be a whole number"
        );
        assert_eq!(
            error(r#"{"branch": "a\u0000b"}"#),
            "parameter \"branch\" holds a control character"
        );
        // A line break is text.
        assert!(template.job(&given(r#"{"branch": "a\nb"}"#), false).is_ok());
        // With stand-ins, nothing is required.
        assert!(template.job(&given("{}"), true).is_ok());
    }

    #[test]
    fn a_bad_template_is_refused() {
        let error = |text: &str| Template::parse(&given(text)).unwrap_err();
        let with = |extra: &str| {
            format!(r#"{{"os":"linux","arch":"amd64","pools":["ci"],"job":{{}}{extra}}}"#)
        };
        assert!(Template::parse(&given(&with(""))).is_ok());
        assert_eq!(
            error(&with(r#","image":"x""#)),
            "a template has no member \"image\""
        );
        assert_eq!(
            error(r#"{"os":"linux","arch":"amd64","pools":[],"job":{}}"#),
            "\"pools\" must name at least one pool"
        );
        assert_eq!(
            error(&with(r#","parameters":[{"name":"a b"}]"#)),
            "the \"name\" of a parameter must be letters, digits, - and _"
        );
        assert_eq!(
            error(&with(r#","parameters":[{"name":"a"},{"name":"a"}]"#)),
            "parameter \"a\" is listed twice"
        );
        assert_eq!(
            error(&with(r#","parameters":[{"name":"a","type":"choice"}]"#)),
            "parameter \"a\" needs \"choices\""
        );
        assert_eq!(
            error(&with(
                r#","parameters":[{"name":"a","type":"choice","choices":["x"],"default":"y"}]"#
            )),
            "the default of parameter \"a\" must be one of: x"
        );
        assert_eq!(
            error(&with(r#","parameters":[{"name":"a","type":"regex"}]"#)),
            "parameter \"a\" has the unknown type \"regex\"; the types are text, bool, int and choice"
        );
    }

    #[test]
    fn the_origin_of_an_address() {
        let origin = |url: &str| origin_of(url);
        assert_eq!(
            origin("https://Build.Example.org/site/index.html").as_deref(),
            Some("https://build.example.org")
        );
        assert_eq!(
            origin("https://build.example.org:443/").as_deref(),
            Some("https://build.example.org")
        );
        assert_eq!(
            origin("http://site.web.garage.localhost:3902/m20/").as_deref(),
            Some("http://site.web.garage.localhost:3902")
        );
        assert_eq!(origin("http://host:80").as_deref(), Some("http://host"));
        assert_eq!(
            origin("https://host:80").as_deref(),
            Some("https://host:80")
        );
        assert_eq!(origin("ftp://host/"), None);
        assert_eq!(origin("https://user@host/"), None);
        assert_eq!(origin("host/path"), None);
    }

    #[test]
    fn a_list_names_what_it_holds_or_everything() {
        let list = vec!["ci".to_string(), "nightly".to_string()];
        assert!(names(&list, "ci"));
        assert!(!names(&list, "release"));
        assert!(names(&["*".to_string()], "release"));
        assert!(!names(&[], "ci"));
    }
}
