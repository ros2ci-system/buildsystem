// Copyright 2026 The ros2ci authors
// SPDX-License-Identifier: Apache-2.0

//! The reconciler: compares what the rosdistro says should exist with
//! what is published, and queues what is missing.
//!
//! It works in steps, and each step reads its whole situation from the
//! database, does at most a little, and writes down what it did. Nothing
//! is remembered in between, so a restart in the middle of anything
//! picks up where the database says things are.
//!
//! **Intake.** It asks the rosdistro's repository which commit its
//! branch is at. For a new commit it runs the release check as a job,
//! and then a source archive job for each release that is new. Until
//! that is all done, builds go on from the last commit that was taken
//! in whole.
//!
//! **Builds.** For each target, each package is in one of the states of
//! the design. A package is up to date when what is published was built
//! from the release's source against the builds of its dependencies
//! that are published now. That one rule gives both the order and the
//! rebuilds: a package waits for its dependencies, and when one of them
//! is published again, with a new rebuild counter, the package is no
//! longer up to date.
//!
//! A step first publishes every build that finished since the last one,
//! on every target, then writes the index of each repository that
//! changed, once, and only then queues builds. Writing an index costs
//! as much as the repository is large, so it is not done per build; and
//! a build is queued only when the index lists what it depends on.
//!
//! **Testing.** Builds are published into a repository's building stage,
//! and that is the index meant above. Last in a step, a target with no
//! build queued or running has its testing stage brought up to date: it
//! is given the largest set of the target's builds in which every build
//! was built against the builds of its dependencies in the set, if that
//! set passes the target's health gate. Main is changed only by a person.

use std::cell::OnceCell;
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::time::Instant;

use ci_http::server::{Request, Response};
use ci_json::Value;
use ci_protocol::Outcome;

use super::archive::{binary_packages, tool_packages, TOOLS_ARCHIVE, TOOL_OVERRIDES};
use super::repositories::{build_list, difference, Place as StagePlace};
use super::{did, json_ok, read_json, reject, str_field, Coordinator, Reject};
use crate::db::{
    ArchivedRelease, Db, Intake, JobStatus, PackageBuild, PublishedBuild, TargetStage, Use,
};
use crate::gitrefs;
use crate::repo::Stage;

/// Where a job runs.
#[derive(Debug, Clone)]
pub(super) struct Place {
    pub(super) pool: String,
    pub(super) os: String,
    pub(super) arch: String,
    /// The job's description, to which parameters are added.
    pub(super) job: Value,
    /// Where the job's container reaches a repository that holds the
    /// tool packages the job runs with, if it installs any.
    repository_url: Option<String>,
}

#[derive(Debug, Clone)]
struct Target {
    name: String,
    place: Place,
    /// The repository its packages are published into.
    repository: String,
    /// Where job containers reach that repository.
    repository_url: String,
    /// The platform rosdep keys are resolved for.
    platform_os: String,
    platform_version: String,
    skip_keys: Vec<String>,
    /// Whether builds for this target run the packages' tests. Without
    /// tests, a package does not wait for what only its tests need.
    tests: bool,
    /// The package names a build may publish, with `{name}` standing for
    /// the ROS package's name with dashes.
    names: Vec<String>,
    /// What a set of builds must hold to be promoted to testing.
    health_gate: HealthGate,
    /// Whether every package must be buildable here. If not, a package
    /// with a rosdep key that has no rule for the platform is not built
    /// for this target, and nor is what depends on it.
    builds_everything: bool,
    /// Whether builds for this target also build the documentation.
    docs: bool,
}

/// A rosdep key of a package that does not resolve on a platform that
/// need not build every package, as the release check reported it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Unresolved {
    package: String,
    os: String,
    version: String,
    key: String,
    /// Only the package's tests need the key.
    test_only: bool,
}

/// The packages that are not built for a target, each with why: those
/// with a key that does not resolve on its platform, and those that
/// depend on one of them. `wanted` holds what each package waits for on
/// this target, so a package whose tests are not run here is not held
/// back by what only its tests need.
fn not_built(
    target: &Target,
    wanted: &WantedPackages,
    unresolved: &[Unresolved],
) -> BTreeMap<String, String> {
    let mut not_built: BTreeMap<String, String> = BTreeMap::new();
    if target.builds_everything {
        return not_built;
    }
    let here = unresolved.iter().filter(|entry| {
        entry.os == target.platform_os
            && entry.version == target.platform_version
            && (target.tests || !entry.test_only)
            && !target.skip_keys.contains(&entry.key)
            && wanted.contains_key(&entry.package)
    });
    let mut keys: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
    for entry in here {
        keys.entry(&entry.package).or_default().insert(&entry.key);
    }
    for (package, keys) in keys {
        let keys: Vec<&str> = keys.into_iter().collect();
        not_built.insert(
            package.to_string(),
            format!(
                "{} {} {} no package on {} {}",
                if keys.len() == 1 {
                    "the rosdep key"
                } else {
                    "the rosdep keys"
                },
                keys.join(", "),
                if keys.len() == 1 { "has" } else { "have" },
                target.platform_os,
                target.platform_version
            ),
        );
    }
    // Then, in rounds, what depends on a package that is not built.
    loop {
        let more: Vec<(String, String)> = wanted
            .iter()
            .filter(|(name, _)| !not_built.contains_key(*name))
            .filter_map(|(name, package)| {
                let on = package
                    .depends
                    .iter()
                    .find(|dep| not_built.contains_key(*dep))?;
                Some((
                    name.clone(),
                    format!("it depends on {on}, which is not built for this target"),
                ))
            })
            .collect();
        if more.is_empty() {
            return not_built;
        }
        not_built.extend(more);
    }
}

/// What a set of builds must hold to be promoted to testing. These are
/// the sync criteria of the existing build farm, under their own names.
#[derive(Debug, Clone, Default)]
struct HealthGate {
    /// Packages that must be in the set.
    packages: Vec<String>,
    /// How many packages the set must hold at least.
    package_count: Option<i64>,
    /// The same as a share of the target's packages, from 0 to 100.
    package_percent: Option<f64>,
}

impl HealthGate {
    fn parse(value: Option<&Value>) -> Result<HealthGate, String> {
        let Some(value) = value.filter(|value| !value.is_null()) else {
            return Ok(HealthGate::default());
        };
        if value.as_object().is_none() {
            return Err("\"health_gate\" must be an object".to_string());
        }
        let package_percent = match value.get("package_percent") {
            None => None,
            Some(percent) => Some(
                percent
                    .as_f64()
                    .filter(|percent| (0.0..=100.0).contains(percent))
                    .ok_or("\"package_percent\" must be a number from 0 to 100")?,
            ),
        };
        Ok(HealthGate {
            packages: strings(value, "packages"),
            package_count: match value.get("package_count") {
                None => None,
                Some(_) => Some(number(value, "package_count", 0)?),
            },
            package_percent,
        })
    }

    /// Why a set of builds may not be promoted, if it may not. `wanted`
    /// is how many packages the target has.
    fn refusal(&self, wanted: usize, set: &BTreeMap<String, String>) -> Option<String> {
        let missing: Vec<&str> = self
            .packages
            .iter()
            .filter(|package| !set.contains_key(*package))
            .map(String::as_str)
            .collect();
        if !missing.is_empty() {
            return Some(format!(
                "the health gate needs {}, and the consistent set does not hold {}",
                missing.join(", "),
                if missing.len() == 1 { "it" } else { "them" }
            ));
        }
        let mut needed = self.package_count.unwrap_or(0) as usize;
        if let Some(percent) = self.package_percent {
            needed = needed.max((wanted as f64 * percent / 100.0) as usize);
        }
        (set.len() < needed).then(|| {
            format!(
                "the health gate needs {needed} packages, and the consistent set holds {}",
                set.len()
            )
        })
    }
}

#[derive(Debug, Clone)]
struct Config {
    enabled: bool,
    /// Whether these are the settings of the tools and not of a
    /// distribution. The tools are no distribution's: they are taken in
    /// and built by themselves, for targets of their own, and filed in
    /// the repositories under the name [`TOOLS_ARCHIVE`], which stands
    /// here where a distribution's name does.
    is_tools: bool,
    rosdistro: String,
    /// The rosdistro's repository and branch, to ask for its commit.
    rosdistro_repository: String,
    rosdistro_branch: String,
    /// Where the rosdistro's files are read from, without the commit.
    rosdistro_files: String,
    poll_seconds: i64,
    /// How many times a failed build is tried again.
    build_retries: i64,
    /// The delay before the first retry; it doubles each time.
    retry_backoff_seconds: i64,
    /// How long after a build that has used its retries failed it is
    /// tried once more, and so on after each failure; 0 for never.
    failed_retry_seconds: i64,
    check: Place,
    archive: Place,
    /// In the settings of the tools: where the tool packages are built,
    /// by the format of their packages, "deb" or "rpm": what the builds
    /// need that is not a ROS package. The tools of a format without a
    /// place are left alone. A distribution has none.
    tools: BTreeMap<String, Place>,
    /// In the settings of the tools: where the tools of a rosdistro are
    /// checked and archived: a place that needs none of them, because
    /// this comes before any of them is built.
    tools_check: Option<Place>,
    targets: Vec<Target>,
}

fn text(value: &Value, name: &str) -> Result<String, String> {
    value
        .get(name)
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty() && !text.chars().any(char::is_control))
        .map(str::to_string)
        .ok_or_else(|| format!("\"{name}\" must be a line of text"))
}

fn number(value: &Value, name: &str, default: i64) -> Result<i64, String> {
    match value.get(name) {
        None => Ok(default),
        Some(given) => given
            .as_i64()
            .filter(|n| *n >= 0)
            .ok_or_else(|| format!("\"{name}\" must be a whole number")),
    }
}

fn strings(value: &Value, name: &str) -> Vec<String> {
    value
        .get(name)
        .and_then(Value::as_array)
        .unwrap_or_default()
        .iter()
        .filter_map(Value::as_str)
        .map(str::to_string)
        .collect()
}

fn list<'a>(value: &'a Value, name: &str) -> &'a [Value] {
    value
        .get(name)
        .and_then(Value::as_array)
        .unwrap_or_default()
}

fn word<'a>(value: &'a Value, name: &str) -> &'a str {
    value.get(name).and_then(Value::as_str).unwrap_or("")
}

pub(super) fn place(value: &Value, what: &str) -> Result<Place, String> {
    let label = |name: &str| {
        text(value, name)
            .ok()
            .filter(|text| super::is_label(text))
            .ok_or_else(|| format!("{what}: \"{name}\" must be a short lower-case name"))
    };
    let job = value
        .get("job")
        .filter(|job| job.as_object().is_some())
        .ok_or_else(|| format!("{what}: \"job\" must be a job description"))?;
    let repository_url = match value.get("repository_url").filter(|url| !url.is_null()) {
        None => None,
        Some(url) => Some(
            url.as_str()
                .filter(|url| url.starts_with("http://") || url.starts_with("https://"))
                .ok_or_else(|| format!("{what}: \"repository_url\" must be an http(s) URL"))?
                .to_string(),
        ),
    };
    Ok(Place {
        pool: label("pool")?,
        os: label("os")?,
        arch: label("arch")?,
        job: job.clone(),
        repository_url,
    })
}

impl Config {
    /// How long after its failure a build that has failed `attempts`
    /// times in a row is tried again, in seconds; `None` for not until
    /// something it is made from changes. The first retries come soon,
    /// with a delay that doubles, to cover a build that fails by chance.
    /// After those it is tried at a longer interval, a day unless set
    /// otherwise: what broke it may have been mended somewhere that is
    /// not among its inputs, such as a system package.
    fn retry_delay(&self, attempts: i64) -> Option<i64> {
        if attempts <= self.build_retries {
            let doublings = (attempts - 1).clamp(0, 16) as u32;
            Some(self.retry_backoff_seconds << doublings)
        } else {
            (self.failed_retry_seconds > 0).then_some(self.failed_retry_seconds)
        }
    }

    fn parse(value: &Value) -> Result<Config, String> {
        let part = |name: &str| {
            value
                .get(name)
                .ok_or_else(|| format!("\"{name}\" is missing"))
        };
        let is_tools = match value.get("kind").map(Value::as_str) {
            None | Some(Some("distribution")) => false,
            Some(Some("tools")) => true,
            Some(_) => return Err("\"kind\" must be \"distribution\" or \"tools\"".to_string()),
        };
        let mut targets = Vec::new();
        for target in list(value, "targets") {
            let name = text(target, "name")?;
            let platform = target
                .get("platform")
                .ok_or_else(|| format!("target {name}: \"platform\" is missing"))?;
            let names = strings(target, "names");
            // A tool's packages are named by its own entry.
            if names.is_empty() && !is_tools {
                return Err(format!("target {name}: \"names\" is missing"));
            }
            targets.push(Target {
                place: place(target, &format!("target {name}"))?,
                repository: text(target, "repository")?,
                repository_url: text(target, "repository_url")?,
                platform_os: text(platform, "os")?,
                platform_version: text(platform, "version")?,
                skip_keys: strings(target, "skip_keys"),
                tests: target.get("tests").and_then(Value::as_bool).unwrap_or(true),
                names,
                health_gate: HealthGate::parse(target.get("health_gate"))
                    .map_err(|message| format!("target {name}: {message}"))?,
                builds_everything: match target.get("unresolved_keys").map(Value::as_str) {
                    None | Some(Some("fail")) => true,
                    Some(Some("unsupported")) => false,
                    Some(_) => {
                        return Err(format!(
                            "target {name}: \"unresolved_keys\" must be \"fail\" or \"unsupported\""
                        ))
                    }
                },
                docs: target.get("docs").and_then(Value::as_bool).unwrap_or(false),
                name,
            });
        }
        if targets.iter().filter(|target| target.docs).count() > 1 {
            return Err(
                "only one target may have \"docs\": the documentation of a package is built once"
                    .to_string(),
            );
        }
        if targets.is_empty() {
            return Err("\"targets\" must name at least one target".to_string());
        }
        let mut seen = BTreeSet::new();
        if !targets.iter().all(|target| seen.insert(&target.name)) {
            return Err("two targets have the same name".to_string());
        }
        let rosdistro = match is_tools {
            true => TOOLS_ARCHIVE.to_string(),
            false => text(value, "rosdistro")?,
        };
        if rosdistro == TOOLS_ARCHIVE && !is_tools {
            return Err(format!("a distribution cannot be named {TOOLS_ARCHIVE:?}"));
        }
        // The tools: a place to check them, and one to build them for
        // each format of package.
        const TOOLS: &str = "\"tools\" must give a place to \"check\" the tools and a place to \
                             build them for \"deb\", for \"rpm\" or for both";
        let mut tools = BTreeMap::new();
        let mut tools_check = None;
        // A distribution's settings from before the tools had their own
        // may still name places for them; they are not read.
        let given = value.get("tools").filter(|tools| !tools.is_null());
        if is_tools && given.is_none() {
            return Err(TOOLS.to_string());
        }
        if let Some(places) = given.filter(|_| is_tools) {
            for (name, value) in places.as_object().ok_or(TOOLS)? {
                let place = place(value, &format!("tools: {name}"))?;
                match name.as_str() {
                    "check" => tools_check = Some(place),
                    "deb" | "rpm" => {
                        tools.insert(name.clone(), place);
                    }
                    _ => return Err(TOOLS.to_string()),
                }
            }
            if tools.is_empty() || tools_check.is_none() {
                return Err(TOOLS.to_string());
            }
        }
        Ok(Config {
            enabled: value
                .get("enabled")
                .and_then(Value::as_bool)
                .unwrap_or(true),
            is_tools,
            rosdistro,
            rosdistro_repository: text(value, "rosdistro_repository")?,
            rosdistro_branch: text(value, "rosdistro_branch")?,
            rosdistro_files: text(value, "rosdistro_files")?,
            poll_seconds: number(value, "poll_seconds", 300)?.max(10),
            build_retries: number(value, "build_retries", 2)?,
            retry_backoff_seconds: number(value, "retry_backoff_seconds", 600)?.max(1),
            failed_retry_seconds: number(value, "failed_retry_seconds", 86_400)?,
            // The tools have no releases to check or archive.
            check: match (&tools_check, value.get("check")) {
                (Some(place), None) => place.clone(),
                _ => place(part("check")?, "check")?,
            },
            archive: match (&tools_check, value.get("archive")) {
                (Some(place), None) => place.clone(),
                _ => place(part("archive")?, "archive")?,
            },
            tools,
            tools_check,
            targets,
        })
    }

    fn rosdistro_url(&self, commit: &str) -> String {
        format!("{}/{commit}", self.rosdistro_files.trim_end_matches('/'))
    }
}

/// A job description with parameters added, and its inputs set if given.
pub(super) fn job_with(
    job: &Value,
    parameters: Vec<(&str, Value)>,
    inputs: Option<Value>,
) -> Value {
    let mut members: Vec<(String, Value)> = job.as_object().unwrap_or_default().to_vec();
    let mut merged = match members.iter().position(|(name, _)| name == "parameters") {
        Some(index) => match members.remove(index).1 {
            Value::Object(existing) => existing,
            _ => Vec::new(),
        },
        None => Vec::new(),
    };
    for (name, value) in parameters {
        merged.retain(|(existing, _)| existing != name);
        merged.push((name.to_string(), value));
    }
    members.push(("parameters".to_string(), Value::Object(merged)));
    if let Some(inputs) = inputs {
        members.retain(|(name, _)| name != "inputs");
        members.push(("inputs".to_string(), inputs));
    }
    Value::Object(members)
}

/// The state of an intake as it is shown. The intake of a commit's
/// tools comes before that of its releases, and is told from it.
fn shown_state(intake: &Intake) -> String {
    match (intake.kind.as_str(), intake.state.as_str()) {
        ("tools", "checking") => "checking the tools".to_string(),
        ("tools", "archiving") => "archiving the tools".to_string(),
        (_, state) => state.to_string(),
    }
}

/// A package the rosdistro says should exist.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Wanted {
    repository: String,
    version: String,
    /// Where its release came from, as the archive recorded it.
    url: String,
    tag: String,
    /// The hash of the archived tarball of its release.
    sha256: String,
    /// The packages it depends on, of those that are wanted too.
    depends: Vec<String>,
    /// The packages only its tests depend on.
    test_depends: Vec<String>,
    /// The groups it is a member of.
    groups: Vec<String>,
    /// The other packages in the groups it depends on. It is built and
    /// run with those of them that are built for a target, and is not
    /// held back by one that is not.
    group_members: Vec<String>,
    /// How its build differs from the build every package gets, as JSON
    /// by package format, or nothing. For one target it holds only the
    /// settings for the format of that target's packages.
    build: String,
    /// Whether its documentation is built. A release may say that it
    /// has none to build, as the real rosdistro does by giving a
    /// repository no `doc` entry. It is no input of the build: the
    /// packages are the same with or without their pages.
    docs: bool,
    /// For a tool, which is not a ROS package: the packages its build
    /// leaves, each with the whole version it carries. Empty for a ROS
    /// package.
    tool: Vec<(String, String)>,
    /// For a tool: what its entry says in place of its `stdeb.cfg`,
    /// which its build is told.
    overrides: Vec<(&'static str, String)>,
    /// For a binary, a tool that is fetched and not built: the package
    /// files to fetch, as JSON, or nothing.
    fetch: String,
    /// For a tool: the format of its packages, "deb" or "rpm". It is
    /// built for the targets with packages of that format.
    format: &'static str,
    /// For a tool whose packages follow the repository they are
    /// published in: their versions do not have its suffix yet.
    dist: bool,
}

impl Wanted {
    fn is_tool(&self) -> bool {
        !self.tool.is_empty()
    }
}

/// Keeps of each package's build settings only those for one package
/// format, so that a setting for another format does not make a build
/// here a different build.
fn settings_for(wanted: &mut WantedPackages, format: &str) {
    for package in wanted.values_mut() {
        if package.build.is_empty() {
            continue;
        }
        let settings = ci_json::parse(&package.build)
            .ok()
            .and_then(|build| build.get(format).cloned());
        package.build = match settings {
            Some(settings) => Value::Object(vec![(format.to_string(), settings)]).to_json(),
            None => String::new(),
        };
    }
}

/// The packages with what each waits for on a target: what it depends
/// on, and what its tests depend on if the target runs tests.
fn waits_for(target: &Target, wanted: &WantedPackages) -> WantedPackages {
    wanted
        .iter()
        .map(|(name, package)| {
            let mut package = package.clone();
            if target.tests {
                let test_depends = std::mem::take(&mut package.test_depends);
                package.depends.extend(test_depends);
                package.depends.sort();
                package.depends.dedup();
            }
            (name.clone(), package)
        })
        .collect()
}

/// The packages that are built for a target, each with what it waits for
/// there and with the build settings for the target's package format,
/// and the packages that are not built there, each with why.
///
/// A package that depends on a group waits for the members of the group
/// that are built here, and only for those: a member that is not built
/// for this target does not take the package with it.
fn built_here(
    target: &Target,
    wanted: &WantedPackages,
    unresolved: &[Unresolved],
    format: &str,
    suffix: &str,
) -> (WantedPackages, BTreeMap<String, String>) {
    let mut wanted = waits_for(target, wanted);
    // A tool is built where its packages can be installed.
    wanted.retain(|_, package| !package.is_tool() || package.format == format);
    // Its packages may carry the suffix of the target's repository, as
    // "%{?dist}" in a spec asks; its build is told the suffix.
    for package in wanted.values_mut().filter(|package| package.dist) {
        for (_, version) in &mut package.tool {
            version.push_str(suffix);
        }
        package.overrides.push(("dist", suffix.to_string()));
        package.dist = false;
    }
    settings_for(&mut wanted, format);
    // What is not built here is set aside before anything is ordered.
    let not_built = not_built(target, &wanted, unresolved);
    wanted.retain(|name, _| !not_built.contains_key(name));
    let here: BTreeSet<String> = wanted.keys().cloned().collect();
    for package in wanted.values_mut() {
        let members = std::mem::take(&mut package.group_members);
        package
            .depends
            .extend(members.into_iter().filter(|member| here.contains(member)));
        package.depends.sort();
        package.depends.dedup();
    }
    (wanted, not_built)
}

/// Why a package that is in a dependency cycle, or behind one, is blocked.
const CYCLE_REASON: &str = "it is part of a dependency cycle, or depends on one";

/// Drops the message of a package that is looked at as one that is built
/// for the target and can be ordered, unless the message is its own.
///
/// A package's message is why its last build failed, which stands for as
/// long as that build is the last. While a package is not built for the
/// target, or is in a dependency cycle, the message says that instead,
/// and that reason must not outlive the status it was for: a package
/// that is only waiting for what it depends on would go on saying it is
/// not built here.
fn without_stale_reason(row: &mut PackageBuild) {
    if row.state != "failed" || row.status == "unsupported" || row.message == CYCLE_REASON {
        row.message.clear();
    }
}

/// Puts packages in an order in which each comes after everything it
/// depends on. Returns the order and the packages that could not be
/// placed, which are the ones in or behind a dependency cycle.
fn build_order(packages: &BTreeMap<String, Wanted>) -> (Vec<String>, Vec<String>) {
    let mut placed = BTreeSet::new();
    let mut order = Vec::new();
    loop {
        let ready: Vec<&String> = packages
            .iter()
            .filter(|(name, wanted)| {
                !placed.contains(*name) && wanted.depends.iter().all(|dep| placed.contains(dep))
            })
            .map(|(name, _)| name)
            .collect();
        if ready.is_empty() {
            break;
        }
        for name in ready {
            placed.insert(name.clone());
            order.push(name.clone());
        }
    }
    let stuck = packages
        .keys()
        .filter(|name| !placed.contains(*name))
        .cloned()
        .collect();
    (order, stuck)
}

/// What a build of a package is made from: the release's source, the
/// build settings its release declares, and the published build of each
/// dependency. Two builds with the same inputs would be the same build.
/// The settings follow the source's hash in the same word: they hold no
/// blanks, and a build without any has the inputs it always had.
fn inputs_of(wanted: &Wanted, published: &BTreeMap<String, (String, i64)>) -> Option<String> {
    let mut inputs = format!("{} {}", wanted.version, wanted.sha256);
    if !wanted.build.is_empty() {
        inputs.push('+');
        inputs.push_str(&wanted.build);
    }
    // A tool's packages carry versions that its entry can change.
    for (name, version) in &wanted.tool {
        inputs.push_str(&format!("+{name}={version}"));
    }
    for dep in &wanted.depends {
        let (version, revision) = published.get(dep)?;
        inputs.push_str(&format!(" {dep}={version}-{revision}"));
    }
    Some(inputs)
}

/// The dependency builds among a build's inputs, as `name=version-counter`
/// separated by blanks.
fn built_against(inputs: &str) -> String {
    inputs.split(' ').skip(2).collect::<Vec<_>>().join(" ")
}

/// The largest set of builds in which every build was built against the
/// builds of its dependencies that are in the set. `builds` gives, for
/// each package that has one, its build as `version-counter` and what
/// that was built against, as `name=version-counter` separated by
/// blanks; a build for which that is not known is in no set. Returns
/// the packages of the set, each with its build.
fn consistent_set(builds: &BTreeMap<String, (String, Option<String>)>) -> BTreeMap<String, String> {
    // A package, its build, and the builds that one was built against.
    type Candidate<'a> = (&'a String, &'a String, Vec<(&'a str, &'a str)>);
    let mut left: Vec<Candidate<'_>> = builds
        .iter()
        .filter_map(|(name, (build, against))| {
            let against = against.as_ref()?;
            let parts: Option<Vec<(&str, &str)>> = against
                .split(' ')
                .filter(|part| !part.is_empty())
                .map(|part| part.split_once('='))
                .collect();
            Some((name, build, parts?))
        })
        .collect();
    // In rounds: a build joins once all it was built against has joined.
    // What is left at the end waits for something that never will.
    let mut set: BTreeMap<String, String> = BTreeMap::new();
    loop {
        let before = set.len();
        left.retain(|(name, build, against)| {
            let joins = against
                .iter()
                .all(|(dependency, with)| set.get(*dependency).is_some_and(|has| has == with));
            if joins {
                set.insert((*name).clone(), (*build).clone());
            }
            !joins
        });
        if set.len() == before {
            return set;
        }
    }
}

/// The packages the rosdistro says should exist, by name.
/// What a package's builds are filed under in a repository: the name of
/// the distribution, or of the tools, a dot and the package's name. A
/// repository holds the packages of several distributions and the tools.
fn filed_as(config: &Config, package: &str) -> String {
    format!("{}.{package}", config.rosdistro)
}

/// Of the builds of a repository, those of this distribution, or of the
/// tools, each under its package's name alone.
fn own_builds(config: &Config, builds: Vec<PublishedBuild>) -> Vec<PublishedBuild> {
    let prefix = format!("{}.", config.rosdistro);
    builds
        .into_iter()
        .filter_map(|mut build| {
            build.package = build.package.strip_prefix(&prefix)?.to_string();
            Some(build)
        })
        .collect()
}

/// Builds as the repository files them, from builds under their
/// packages' names.
fn filed_builds(config: &Config, builds: Vec<PublishedBuild>) -> Vec<PublishedBuild> {
    builds
        .into_iter()
        .map(|mut build| {
            build.package = filed_as(config, &build.package);
            build
        })
        .collect()
}

type WantedPackages = BTreeMap<String, Wanted>;

/// Where the tools stand.
enum ToolsState {
    /// There are no settings for tools, or they are switched off.
    None,
    /// They are being taken in or built, or their last intake failed.
    Busy,
    /// They are taken in and built as far as they can be, from this
    /// commit, if they are read from the rosdistro that is asked about.
    At(Option<String>),
}

/// What a step did, for one line in the log.
#[derive(Default)]
struct Done {
    published: usize,
    failed: usize,
    indexes: usize,
    queued: usize,
    /// Targets whose testing stage was changed.
    promoted: usize,
}

/// Where a target's packages stand in the middle of a step: after its
/// finished builds were published, before anything is queued.
struct Progress {
    /// The packages built for this target, each with what it waits for
    /// here.
    wanted: WantedPackages,
    /// The packages that are not built for this target, each with why.
    not_built: BTreeMap<String, String>,
    order: Vec<String>,
    stuck: Vec<String>,
    rows: BTreeMap<String, PackageBuild>,
    /// The published build of each package: its version and counter.
    published: BTreeMap<String, (String, i64)>,
    /// The packages whose build is still queued or running.
    unfinished: BTreeSet<String>,
}

impl Coordinator {
    /// The settings of every distribution, in the order of their names.
    fn reconciler_configs(&self) -> Result<Vec<Config>, String> {
        self.db
            .reconciler_configs()
            .map_err(|e| e.to_string())?
            .iter()
            .map(|stored| {
                let value = ci_json::parse(stored).map_err(|e| e.to_string())?;
                Config::parse(&value)
            })
            .collect()
    }

    /// The settings of the distribution a call is about. A call need not
    /// name the distribution while there is only one.
    fn distribution_named(&self, name: Option<&str>) -> Result<Config, Reject> {
        let mut configs = self
            .reconciler_configs()
            .map_err(|message| Reject(500, message))?;
        if configs.is_empty() {
            return Err(reject(404, "the reconciler is not configured"));
        }
        // The tools are named as a distribution is, and are never
        // what a call without a name means.
        if let Some(name) = name {
            return configs
                .into_iter()
                .find(|config| config.rosdistro == name)
                .ok_or_else(|| Reject(404, format!("there is no distribution named {name}")));
        }
        configs.retain(|config| !config.is_tools);
        match name {
            Some(_) => unreachable!("a name was looked up above"),
            None if configs.is_empty() => Err(reject(404, "no distribution is configured")),
            None if configs.len() == 1 => Ok(configs.remove(0)),
            None => Err(Reject(
                400,
                format!(
                    "\"rosdistro\" must say which distribution: {}",
                    configs
                        .iter()
                        .map(|config| config.rosdistro.as_str())
                        .collect::<Vec<_>>()
                        .join(", ")
                ),
            )),
        }
    }

    /// One step of the reconciler. Called every few seconds. Each
    /// distribution has its own step, and trouble in one does not keep
    /// the others from theirs.
    pub fn reconcile(&self) -> Result<(), String> {
        let configs = self.reconciler_configs()?;
        let _guard = self.reconciling.lock().unwrap_or_else(|e| e.into_inner());
        let mut trouble = Vec::new();
        // The tools first: a distribution's step waits for them.
        let tools_first = configs
            .iter()
            .filter(|config| config.is_tools)
            .chain(configs.iter().filter(|config| !config.is_tools));
        for config in tools_first.filter(|config| config.enabled) {
            if let Err(message) = self.reconcile_distribution(config) {
                trouble.push(match configs.len() {
                    1 => message,
                    _ => format!("{}: {message}", config.rosdistro),
                });
            }
        }
        match trouble.is_empty() {
            true => Ok(()),
            false => Err(trouble.join("; ")),
        }
    }

    /// One step for one distribution.
    fn reconcile_distribution(&self, config: &Config) -> Result<(), String> {
        self.intake_step(config)?;
        let Some((commit, wanted, unresolved)) = self.wanted_packages(config)? else {
            return Ok(());
        };
        let mut done = Done::default();
        // First every target's finished builds are published, then each
        // repository's index is written once, and only then is anything
        // queued: a build is queued when the index lists what it
        // depends on.
        let started = Instant::now();
        let (mine_before, all_before) = (Db::thread_use(), self.db.total_use());
        let mut progress = Vec::new();
        for target in &config.targets {
            progress.push(self.finished_builds(config, target, &wanted, &unresolved, &mut done)?);
        }
        let published = Instant::now();
        let repositories: BTreeSet<&str> = config
            .targets
            .iter()
            .map(|target| target.repository.as_str())
            .collect();
        for repository in repositories {
            let written = self
                .write_stale_index(repository)
                .map_err(|Reject(_, message)| {
                    format!("writing the index of {repository}: {message}")
                })?;
            done.indexes += written;
        }
        let indexed = Instant::now();
        let (mine_indexed, all_indexed) = (Db::thread_use(), self.db.total_use());
        let mut waiting = Vec::new();
        for (target, progress) in config.targets.iter().zip(progress) {
            // What a target's jobs are told the distribution holds: the
            // packages built for that target, so that a group has the
            // members it has there. The same for every job of the target
            // in this step, so it is made once, and only if a job is
            // queued.
            let distribution = OnceCell::new();
            waiting.push(self.queue_builds(
                config,
                target,
                &commit,
                progress,
                &distribution,
                &mut done,
            )?);
        }
        // Last, the testing stage of each target that has come to rest.
        let stages = self.db.target_stages().map_err(|e| e.to_string())?;
        for (target, waiting) in config.targets.iter().zip(waiting) {
            let stage = stages.get(&target.name).cloned().unwrap_or_default();
            self.promote_testing(
                config,
                target,
                &wanted,
                &unresolved,
                waiting,
                &stage,
                &mut done,
            )?;
        }
        if done.promoted > 0 {
            for target in &config.targets {
                self.write_stale_index(&target.repository)
                    .map_err(|Reject(_, message)| {
                        format!("writing the index of {}: {message}", target.repository)
                    })?;
            }
        }
        if done.published + done.failed + done.queued > 0 {
            eprintln!(
                "reconciler: {}: step: published {} builds in {} ms, {} failed, wrote {} indexes in {} ms, queued {} builds in {} ms",
                config.rosdistro,
                done.published,
                (published - started).as_millis(),
                done.failed,
                done.indexes,
                (indexed - published).as_millis(),
                done.queued,
                indexed.elapsed().as_millis(),
            );
            // Where the time went: this thread's turns on the one
            // database connection, and everybody's.
            let line = |phase: &str, mine: Use, all: Use| {
                eprintln!(
                    "reconciler: step: {phase}: {} database calls, waited {} ms for the connection, used it for {} ms; all callers: {} calls, waited {} ms, used it for {} ms",
                    mine.calls,
                    mine.waited_micros / 1000,
                    mine.held_micros / 1000,
                    all.calls,
                    all.waited_micros / 1000,
                    all.held_micros / 1000,
                );
            };
            line(
                "before queueing",
                mine_indexed - mine_before,
                all_indexed - all_before,
            );
            line(
                "queueing",
                Db::thread_use() - mine_indexed,
                self.db.total_use() - all_indexed,
            );
        }
        Ok(())
    }

    fn submit_internal(&self, place: &Place, description: &Value) -> Result<i64, String> {
        self.submit_description(
            &place.pool,
            &place.os,
            &place.arch,
            description,
            &crate::db::JobOrigin {
                by_reconciler: true,
                ..crate::db::JobOrigin::default()
            },
        )
        .map_err(|Reject(_, message)| message)
    }

    /// A job's `results.json`, if it left one.
    fn job_results(&self, job: &JobStatus) -> Option<Value> {
        job.artifacts.iter().find(|a| a.path == "results.json")?;
        let path = self.artifact_dir(job.id, job.attempt).join("results.json");
        ci_json::parse_bytes(&fs::read(path).ok()?).ok()
    }

    // -----------------------------------------------------------------
    // Intake
    // -----------------------------------------------------------------

    /// One step of taking a rosdistro commit in.
    ///
    /// A commit's tools are taken in first, by themselves: checked and
    /// archived where none of them is needed. Its releases are checked
    /// after that, when the builds of the tools have come to rest,
    /// because the release check runs with tools that are tool
    /// packages. Without a place for tools there are only the releases.
    fn intake_step(&self, config: &Config) -> Result<(), String> {
        let err = |e: ci_postgres::Error| e.to_string();
        // The settings of the tools take the tools of a commit in, and
        // a distribution's its releases.
        let with_tools = config.is_tools;
        let tools = match with_tools {
            true => self
                .db
                .latest_intake_of(&config.rosdistro, true)
                .map_err(err)?,
            false => None,
        };
        match &tools {
            Some(intake) if intake.state == "checking" => {
                return self.tools_checked(config, intake)
            }
            Some(intake) if intake.state == "archiving" => {
                return self.intake_archived(config, intake)
            }
            _ => {}
        }
        let releases = self
            .db
            .latest_intake_of(&config.rosdistro, false)
            .map_err(err)?;
        match &releases {
            Some(intake) if intake.state == "checking" => {
                return self.intake_checked(config, intake)
            }
            Some(intake) if intake.state == "archiving" => {
                return self.intake_archived(config, intake)
            }
            _ => {}
        }
        // The track a commit starts on, and so the one a new commit is
        // told from.
        let latest = match with_tools {
            true => tools,
            false => releases,
        };
        // A distribution's release check runs with the tools, so it
        // waits for them: nothing of a commit's releases is looked at
        // until the tools are taken in and built as far as they can be.
        // It looks again at its next step, with what it was asked kept.
        let tools_at = match with_tools {
            true => None,
            false => match self.tools_state(config)? {
                ToolsState::None => None,
                ToolsState::Busy => return Ok(()),
                ToolsState::At(commit) => Some(commit),
            },
        };
        let asked = self
            .db
            .take_intake_request(&config.rosdistro)
            .map_err(err)?;
        if !asked
            && !self
                .db
                .reconciler_poll_due(&config.rosdistro, config.poll_seconds)
                .map_err(err)?
        {
            return Ok(());
        }
        let commit = gitrefs::branch_commit(
            &self.forges,
            &config.rosdistro_repository,
            &config.rosdistro_branch,
        )?;
        if !asked && latest.is_some_and(|intake| intake.commit == commit) {
            return Ok(());
        }
        // The tools of this very commit come first, where the tools are
        // read from the same rosdistro: they are asked to look, and this
        // distribution looks again when they have.
        if tools_at.is_some_and(|at| at.is_some_and(|at| at != commit)) {
            self.db.ask_for_intake(Some(TOOLS_ARCHIVE)).map_err(err)?;
            self.db
                .ask_for_intake(Some(&config.rosdistro))
                .map_err(err)?;
            return Ok(());
        }
        match with_tools {
            true => self.tools_start(config, &commit),
            false => self.intake_start(config, &commit),
        }
    }

    /// Where the tools stand, for a distribution that is about to look
    /// at a commit.
    fn tools_state(&self, config: &Config) -> Result<ToolsState, String> {
        let configs = self.reconciler_configs()?;
        let Some(tools) = configs
            .iter()
            .find(|config| config.is_tools && config.enabled)
        else {
            return Ok(ToolsState::None);
        };
        let intake = self
            .db
            .latest_intake_of(&tools.rosdistro, true)
            .map_err(|e| e.to_string())?;
        match intake {
            Some(intake) if intake.state == "done" && self.tools_have_come_to_rest(tools)? => {
                // Only a rosdistro the tools are read from too has
                // commits to tell theirs from.
                let same = tools.rosdistro_repository == config.rosdistro_repository
                    && tools.rosdistro_branch == config.rosdistro_branch;
                Ok(ToolsState::At(same.then_some(intake.commit)))
            }
            _ => Ok(ToolsState::Busy),
        }
    }

    /// Whether every tool has been built for every target that takes
    /// it, as far as it can be: none waits in the queue, is being built
    /// or waits for another that is. One that failed has come to rest
    /// too, and so has one behind it; what needs it will say so.
    fn tools_have_come_to_rest(&self, config: &Config) -> Result<bool, String> {
        let Some((_, wanted, unresolved)) = self.wanted_packages(config)? else {
            return Ok(true);
        };
        for target in &config.targets {
            let (format, suffix) = self.package_format(target)?;
            let (here, _) = built_here(target, &wanted, &unresolved, &format, &suffix);
            let rows: BTreeMap<String, PackageBuild> = self
                .db
                .package_builds(&target.name)
                .map_err(|e| e.to_string())?
                .into_iter()
                .map(|row| (row.package.clone(), row))
                .collect();
            let mut given_up = BTreeSet::new();
            for name in &build_order(&here).0 {
                let tool = &here[name];
                if !tool.is_tool() {
                    continue;
                }
                match rows.get(name) {
                    Some(row) if row.status == "up_to_date" && row.version == tool.version => {}
                    Some(row) if row.status == "failed" || row.status == "unsupported" => {
                        given_up.insert(name.clone());
                    }
                    _ if tool.depends.iter().any(|dep| given_up.contains(dep)) => {
                        given_up.insert(name.clone());
                    }
                    _ => return Ok(false),
                }
            }
        }
        Ok(true)
    }

    /// The tools and binaries of a place's job: where it installs the
    /// tool packages it runs with from, if the place names a repository.
    fn job_repositories(&self, place: &Place) -> Result<Option<Value>, String> {
        let Some(url) = &place.repository_url else {
            return Ok(None);
        };
        let key = self
            .signing_key
            .as_ref()
            .ok_or("the coordinator has no signing key")?
            .public_key_armored();
        Ok(Some(Value::Array(vec![Value::object([
            ("url", Value::from(url.as_str())),
            ("key", Value::from(key)),
        ])])))
    }

    /// Starts taking a commit in: its tools are checked first.
    fn tools_start(&self, config: &Config, commit: &str) -> Result<(), String> {
        let place = config
            .tools_check
            .as_ref()
            .ok_or("there is no place to check the tools")?;
        let description = job_with(
            &place.job,
            vec![
                ("job", Value::from("tools_check")),
                ("rosdistro_url", Value::from(config.rosdistro_url(commit))),
                ("archived_tools", Value::Array(self.archived_tools(config)?)),
            ],
            None,
        );
        let job_id = self.submit_internal(place, &description)?;
        self.db
            .start_intake(&config.rosdistro, commit, job_id, true)
            .map_err(|e| e.to_string())?;
        eprintln!(
            "reconciler: {}: rosdistro commit {commit}: tools check is job {job_id}",
            config.rosdistro
        );
        Ok(())
    }

    /// The tools check has been queued; see whether it is done, and
    /// have each new tool archived.
    fn tools_checked(&self, config: &Config, intake: &Intake) -> Result<(), String> {
        let place = config
            .tools_check
            .as_ref()
            .ok_or("there is no place to check the tools")?;
        let Some(job) = self
            .db
            .job_status(intake.check_job)
            .map_err(|e| e.to_string())?
        else {
            return self.finish_intake(
                intake,
                "failed",
                Value::object([("message", Value::from("the tools check job is gone"))]),
            );
        };
        if job.state != "finished" {
            return Ok(());
        }
        let results = self.job_results(&job).unwrap_or(Value::Null);
        let tools = list(&results, "tools");
        // The binaries are Debian package files.
        let binaries: &[Value] = match config.tools.contains_key("deb") {
            true => list(&results, "binaries"),
            false => &[],
        };
        let mut detail = vec![
            ("tools", Value::Array(tools.to_vec())),
            ("binaries", Value::Array(binaries.to_vec())),
            (
                "problems",
                Value::Array(list(&results, "problems").to_vec()),
            ),
            (
                "moved_tags",
                Value::Array(list(&results, "moved_tool_tags").to_vec()),
            ),
        ];
        let succeeded = job.outcome.as_deref() == Some(Outcome::Success.as_str())
            && word(&results, "status") == "success";
        if !succeeded {
            let message = match word(&results, "message") {
                "" => format!("the tools check, job {}, did not succeed", job.id),
                message => format!("the tools check found {message}"),
            };
            detail.push(("message", Value::from(message)));
            return self.finish_intake(intake, "failed", Value::object(detail));
        }
        let mut archive_jobs = Vec::new();
        for tool in tools {
            if word(tool, "state") != "new" {
                continue;
            }
            let mut parameters = vec![
                ("job", Value::from("tool_archive")),
                (
                    "rosdistro_url",
                    Value::from(config.rosdistro_url(&intake.commit)),
                ),
            ];
            let mut entry = vec![("tool", Value::from(word(tool, "name")))];
            for name in ["name", "url", "version", "tag", "commit", "spec"]
                .into_iter()
                .chain(TOOL_OVERRIDES)
            {
                // A tool's entry need not say how it is versioned.
                let Some(value) = tool.get(name).filter(|value| !value.is_null()) else {
                    continue;
                };
                parameters.push((name, value.clone()));
                entry.push((name, value.clone()));
            }
            let job_id = self.submit_internal(place, &job_with(&place.job, parameters, None))?;
            entry.push(("job_id", Value::Int(job_id)));
            archive_jobs.push(Value::object(entry));
        }
        let state = if archive_jobs.is_empty() {
            "done"
        } else {
            "archiving"
        };
        detail.push(("archive_jobs", Value::Array(archive_jobs)));
        self.finish_intake(intake, state, Value::object(detail))
    }

    fn intake_start(&self, config: &Config, commit: &str) -> Result<(), String> {
        // What the archive holds decides which releases are new. A
        // record without dependencies is from before they were recorded,
        // and is treated as missing so that it is completed.
        let archived: Vec<Value> = self
            .db
            .archived_releases(&config.rosdistro)
            .map_err(|e| e.to_string())?
            .iter()
            .filter(|release| release.record.contains("\"test_depends\""))
            .filter_map(|release| ci_json::parse(&release.record).ok())
            .collect();
        // A platform must resolve every key if one of its targets must
        // build every package.
        let mut platforms: BTreeMap<(String, String), (bool, BTreeSet<String>)> = BTreeMap::new();
        for target in &config.targets {
            let platform = platforms
                .entry((target.platform_os.clone(), target.platform_version.clone()))
                .or_default();
            platform.0 |= target.builds_everything;
            platform.1.extend(target.skip_keys.iter().cloned());
        }
        let targets = platforms
            .into_iter()
            .map(|((os, version), (required, skip_keys))| {
                Value::object([
                    ("os", Value::from(os)),
                    ("version", Value::from(version)),
                    ("required", Value::Bool(required)),
                    ("skip_keys", Value::strings(skip_keys)),
                ])
            })
            .collect();
        let mut parameters = vec![
            ("job", Value::from("release_check")),
            ("rosdistro", Value::from(config.rosdistro.as_str())),
            ("rosdistro_url", Value::from(config.rosdistro_url(commit))),
            ("archived", Value::Array(archived)),
            ("targets", Value::Array(targets)),
        ];
        if let Some(repositories) = self.job_repositories(&config.check)? {
            parameters.push(("repositories", repositories));
        }
        let description = job_with(&config.check.job, parameters, None);
        let job_id = self.submit_internal(&config.check, &description)?;
        self.db
            .start_intake(&config.rosdistro, commit, job_id, false)
            .map_err(|e| e.to_string())?;
        eprintln!(
            "reconciler: {}: rosdistro commit {commit}: release check is job {job_id}",
            config.rosdistro
        );
        Ok(())
    }

    /// The tools the archive holds, as the release check is told them.
    /// None if tool packages are not built.
    fn archived_tools(&self, config: &Config) -> Result<Vec<Value>, String> {
        if config.tools.is_empty() {
            return Ok(Vec::new());
        }
        Ok(self
            .db
            .archived_releases(TOOLS_ARCHIVE)
            .map_err(|e| e.to_string())?
            .iter()
            .filter_map(|tool| ci_json::parse(&tool.record).ok())
            .collect())
    }

    fn finish_intake(&self, intake: &Intake, state: &str, detail: Value) -> Result<(), String> {
        eprintln!(
            "reconciler: rosdistro commit {}: {state}{}",
            intake.commit,
            match word(&detail, "message") {
                "" => String::new(),
                message => format!(" ({message})"),
            }
        );
        self.db
            .update_intake(intake.id, state, &detail.to_json())
            .map_err(|e| e.to_string())
    }

    /// The release check has been queued; see whether it is done.
    fn intake_checked(&self, config: &Config, intake: &Intake) -> Result<(), String> {
        let Some(job) = self
            .db
            .job_status(intake.check_job)
            .map_err(|e| e.to_string())?
        else {
            return self.finish_intake(
                intake,
                "failed",
                Value::object([("message", Value::from("the release check job is gone"))]),
            );
        };
        if job.state != "finished" {
            return Ok(());
        }
        let results = self.job_results(&job).unwrap_or(Value::Null);
        let mut detail = vec![
            (
                "releases",
                Value::Array(list(&results, "releases").to_vec()),
            ),
            (
                "problems",
                Value::Array(list(&results, "problems").to_vec()),
            ),
            (
                "moved_tags",
                Value::Array(list(&results, "moved_tags").to_vec()),
            ),
            (
                "unsupported",
                Value::Array(list(&results, "unsupported").to_vec()),
            ),
        ];
        let succeeded = job.outcome.as_deref() == Some(Outcome::Success.as_str())
            && word(&results, "status") == "success";
        if !succeeded {
            let message = match word(&results, "message") {
                "" => format!("the release check, job {}, did not succeed", job.id),
                message => format!("the release check found {message}"),
            };
            detail.push(("message", Value::from(message)));
            return self.finish_intake(intake, "failed", Value::object(detail));
        }
        let commit = intake.commit.as_str();
        let mut archive_jobs = Vec::new();
        for release in list(&results, "releases") {
            if word(release, "state") != "new" {
                continue;
            }
            let named = ["repository", "url", "version", "tag", "commit"];
            let mut parameters = vec![
                ("job", Value::from("source_archive")),
                ("rosdistro", Value::from(config.rosdistro.as_str())),
                ("rosdistro_url", Value::from(config.rosdistro_url(commit))),
                ("skip", Value::Array(list(release, "skipped").to_vec())),
                (
                    "build",
                    Value::Object(
                        list(release, "packages")
                            .iter()
                            .filter_map(|package| {
                                Some((
                                    word(package, "name").to_string(),
                                    package.get("build")?.clone(),
                                ))
                            })
                            .collect(),
                    ),
                ),
            ];
            if let Some(repositories) = self.job_repositories(&config.archive)? {
                parameters.push(("repositories", repositories));
            }
            let mut entry = Vec::new();
            for name in named {
                parameters.push((name, Value::from(word(release, name))));
                entry.push((name, Value::from(word(release, name))));
            }
            let job_id = self.submit_internal(
                &config.archive,
                &job_with(&config.archive.job, parameters, None),
            )?;
            entry.push(("job_id", Value::Int(job_id)));
            archive_jobs.push(Value::object(entry));
        }
        let state = if archive_jobs.is_empty() {
            "done"
        } else {
            "archiving"
        };
        detail.push(("archive_jobs", Value::Array(archive_jobs)));
        self.finish_intake(intake, state, Value::object(detail))
    }

    /// The source archive jobs have been queued; see whether they are
    /// done, and take their tarballs in.
    fn intake_archived(&self, config: &Config, intake: &Intake) -> Result<(), String> {
        let detail = ci_json::parse(&intake.detail).map_err(|e| e.to_string())?;
        let mut jobs = Vec::new();
        for entry in list(&detail, "archive_jobs") {
            let id = entry.get("job_id").and_then(Value::as_i64).unwrap_or(0);
            match self.db.job_status(id).map_err(|e| e.to_string())? {
                Some(job) if job.state == "finished" => jobs.push((entry, job)),
                Some(_) => return Ok(()),
                None => return Err(format!("source archive job {id} is gone")),
            }
        }
        let mut failure = None;
        for (entry, job) in jobs {
            let is_tool = entry.get("tool").is_some();
            let release = match is_tool {
                true => format!(
                    "the tool {} {}",
                    word(entry, "name"),
                    word(entry, "version")
                ),
                false => format!("{} {}", word(entry, "repository"), word(entry, "version")),
            };
            if job.outcome.as_deref() != Some(Outcome::Success.as_str()) {
                failure = Some(format!(
                    "{release}: the source archive job, {}, did not succeed",
                    job.id
                ));
                continue;
            }
            if is_tool {
                let mut body = vec![("job_id", Value::Int(job.id))];
                for name in ["name", "url", "version", "tag", "commit", "spec"]
                    .into_iter()
                    .chain(TOOL_OVERRIDES)
                {
                    if let Some(value) = entry.get(name) {
                        body.push((name, value.clone()));
                    }
                }
                if let Err(Reject(_, message)) =
                    self.archive_tool("reconciler", &Value::object(body))
                {
                    failure = Some(format!("{release}: {message}"));
                }
                continue;
            }
            let mut body = vec![
                ("job_id", Value::Int(job.id)),
                ("rosdistro", Value::from(config.rosdistro.as_str())),
            ];
            for name in ["repository", "url", "version", "tag", "commit"] {
                body.push((name, Value::from(word(entry, name))));
            }
            if let Err(Reject(_, message)) = self.archive_job("reconciler", &Value::object(body)) {
                failure = Some(format!("{release}: {message}"));
            }
        }
        let mut members: Vec<(String, Value)> = detail.as_object().unwrap_or_default().to_vec();
        match failure {
            Some(message) => {
                members.push(("message".to_string(), Value::from(message)));
                self.finish_intake(intake, "failed", Value::Object(members))
            }
            None => self.finish_intake(intake, "done", Value::Object(members)),
        }
    }

    /// The packages of the last commit whose releases were taken in
    /// whole, with the commit, and the tools of the last commit whose
    /// tools were. The tools of a commit are wanted before its releases
    /// are: they are built first. `None` until there is either.
    fn wanted_packages(
        &self,
        config: &Config,
    ) -> Result<Option<(String, WantedPackages, Vec<Unresolved>)>, String> {
        let err = |e: ci_postgres::Error| e.to_string();
        let releases = self.db.last_done_intake(&config.rosdistro).map_err(err)?;
        let tools = match config.tools_check {
            Some(_) => self
                .db
                .last_done_tools_intake(&config.rosdistro)
                .map_err(err)?,
            None => None,
        };
        let parsed = |intake: &Option<Intake>| match intake {
            Some(intake) => ci_json::parse(&intake.detail).map_err(|e| e.to_string()),
            None => Ok(Value::Null),
        };
        let detail = parsed(&releases)?;
        // An intake from before the tools were taken in by themselves
        // holds them with its releases.
        let tools_detail = match &tools {
            Some(_) => parsed(&tools)?,
            None => detail.clone(),
        };
        let Some(intake) = releases.or(tools) else {
            return Ok(None);
        };
        let mut wanted = BTreeMap::new();
        let mut keys: BTreeMap<String, (Vec<String>, Vec<String>)> = BTreeMap::new();
        // The groups each package depends on, and the members of each group.
        let mut group_depends: BTreeMap<String, Vec<String>> = BTreeMap::new();
        let mut members: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        let releases: Vec<(&str, &str)> = list(&detail, "releases")
            .iter()
            .map(|release| (word(release, "repository"), word(release, "version")))
            .collect();
        // The repositories whose releases say that they have no
        // documentation to build.
        let undocumented: BTreeSet<&str> = list(&detail, "releases")
            .iter()
            .filter(|release| release.get("docs").and_then(Value::as_bool) == Some(false))
            .map(|release| word(release, "repository"))
            .collect();
        let archive: BTreeMap<(String, String), ArchivedRelease> = self
            .db
            .archived_releases_of(&config.rosdistro, &releases)
            .map_err(|e| e.to_string())?
            .into_iter()
            .map(|release| {
                (
                    (release.repository.clone(), release.version.clone()),
                    release,
                )
            })
            .collect();
        for (repository, version) in releases {
            let Some(archived) = archive.get(&(repository.to_string(), version.to_string())) else {
                return Err(format!(
                    "{repository} {version} is not in the source archive"
                ));
            };
            let record = ci_json::parse(&archived.record).map_err(|e| e.to_string())?;
            for package in list(&record, "packages") {
                let name = word(package, "name").to_string();
                keys.insert(
                    name.clone(),
                    (
                        strings(package, "depends"),
                        strings(package, "test_depends"),
                    ),
                );
                group_depends.insert(name.clone(), strings(package, "group_depends"));
                for group in strings(package, "groups") {
                    members.entry(group).or_default().insert(name.clone());
                }
                wanted.insert(
                    name,
                    Wanted {
                        repository: repository.to_string(),
                        version: version.to_string(),
                        url: word(&record, "url").to_string(),
                        tag: word(&record, "tag").to_string(),
                        sha256: archived.sha256.clone(),
                        depends: Vec::new(),
                        test_depends: Vec::new(),
                        groups: strings(package, "groups"),
                        group_members: Vec::new(),
                        build: package.get("build").map(Value::to_json).unwrap_or_default(),
                        docs: !undocumented.contains(repository),
                        tool: Vec::new(),
                        overrides: Vec::new(),
                        fetch: String::new(),
                        format: "",
                        dist: false,
                    },
                );
            }
        }
        // A key that is not one of these packages is something the
        // platform provides, and orders nothing.
        let names: BTreeSet<String> = wanted.keys().cloned().collect();
        for (name, package) in &mut wanted {
            let among = |keys: &[String]| -> Vec<String> {
                keys.iter()
                    .filter(|key| names.contains(*key) && *key != name)
                    .cloned()
                    .collect::<BTreeSet<_>>()
                    .into_iter()
                    .collect()
            };
            package.depends = among(&keys[name].0);
            package.test_depends = among(&keys[name].1);
            package.group_members = group_depends[name]
                .iter()
                .filter_map(|group| members.get(group))
                .flatten()
                .filter(|member| *member != name)
                .cloned()
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect();
        }
        self.add_tools(config, &tools_detail, &mut wanted)?;
        self.add_binaries(config, &tools_detail, &mut wanted)?;
        let unresolved = list(&detail, "unsupported")
            .iter()
            .map(|entry| Unresolved {
                package: word(entry, "package").to_string(),
                os: word(entry, "os").to_string(),
                version: word(entry, "version").to_string(),
                key: word(entry, "key").to_string(),
                test_only: entry
                    .get("test_only")
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
            })
            .collect();
        Ok(Some((intake.commit, wanted, unresolved)))
    }

    /// Adds the tools of an intake to the packages that are wanted,
    /// each under its own name, with the packages its build leaves. A
    /// tool waits for the tools that make what its packages need.
    fn add_tools(
        &self,
        config: &Config,
        detail: &Value,
        wanted: &mut WantedPackages,
    ) -> Result<(), String> {
        if config.tools.is_empty() {
            return Ok(());
        }
        let named: Vec<(&str, &str)> = list(detail, "tools")
            .iter()
            .map(|tool| (word(tool, "name"), word(tool, "version")))
            .collect();
        if named.is_empty() {
            return Ok(());
        }
        let archive = self
            .db
            .archived_releases_of(TOOLS_ARCHIVE, &named)
            .map_err(|e| e.to_string())?;
        let mut tools = Vec::new();
        // Which tool makes each package.
        let mut made_by: BTreeMap<String, String> = BTreeMap::new();
        for (name, version) in named {
            let Some(archived) = archive
                .iter()
                .find(|tool| tool.repository == name && tool.version == version)
            else {
                return Err(format!(
                    "the tool {name} {version} is not in the source archive"
                ));
            };
            if wanted.contains_key(name) {
                return Err(format!("{name} is the name of a tool and of a ROS package"));
            }
            let record = ci_json::parse(&archived.record).map_err(|e| e.to_string())?;
            // A tool with a spec is built as an RPM. One whose format
            // has no place to be built is left alone.
            let format = match record.get("spec") {
                Some(_) => "rpm",
                None => "deb",
            };
            if !config.tools.contains_key(format) {
                continue;
            }
            let packages = tool_packages(&record)
                .ok_or_else(|| format!("the record of the tool {name} {version} is not usable"))?;
            for package in &packages {
                made_by.insert(word(package, "name").to_string(), name.to_string());
            }
            tools.push((
                name.to_string(),
                archived.sha256.clone(),
                record,
                packages,
                format,
            ));
        }
        for (name, sha256, record, packages, format) in tools {
            let depends: BTreeSet<String> = packages
                .iter()
                .flat_map(|package| strings(package, "depends"))
                .filter_map(|needed| made_by.get(&needed))
                .filter(|tool| **tool != name)
                .cloned()
                .collect();
            wanted.insert(
                name.clone(),
                Wanted {
                    repository: name,
                    version: word(&record, "version").to_string(),
                    url: word(&record, "url").to_string(),
                    tag: word(&record, "tag").to_string(),
                    sha256,
                    depends: depends.into_iter().collect(),
                    test_depends: Vec::new(),
                    groups: Vec::new(),
                    group_members: Vec::new(),
                    build: String::new(),
                    docs: false,
                    tool: packages
                        .iter()
                        .map(|package| {
                            (
                                word(package, "name").to_string(),
                                word(package, "version").to_string(),
                            )
                        })
                        .collect(),
                    overrides: TOOL_OVERRIDES
                        .into_iter()
                        .chain(["spec"])
                        .filter_map(|name| Some((name, record.get(name)?.as_str()?.to_string())))
                        .collect(),
                    fetch: String::new(),
                    format,
                    dist: packages.iter().any(|package| package.get("dist").is_some()),
                },
            );
        }
        Ok(())
    }

    /// Adds the binaries of an intake to the packages that are wanted:
    /// sets of package files that are fetched and published unchanged.
    /// Each is under its own name, as a tool is, and what it is "built"
    /// from is the list of its files and their hashes.
    fn add_binaries(
        &self,
        config: &Config,
        detail: &Value,
        wanted: &mut WantedPackages,
    ) -> Result<(), String> {
        if !config.tools.contains_key("deb") {
            return Ok(());
        }
        for binary in list(detail, "binaries") {
            let (name, version) = (word(binary, "name"), word(binary, "version"));
            if wanted.contains_key(name) {
                return Err(format!(
                    "{name} is the name of a binary and of another package"
                ));
            }
            let packages = binary_packages(binary)
                .ok_or_else(|| format!("the binary {name} {version} is not described properly"))?;
            let fetch = Value::Array(packages.clone()).to_json();
            wanted.insert(
                name.to_string(),
                Wanted {
                    repository: name.to_string(),
                    version: version.to_string(),
                    url: String::new(),
                    tag: String::new(),
                    sha256: ci_crypto::hex_encode(&ci_crypto::sha256(fetch.as_bytes())),
                    depends: Vec::new(),
                    test_depends: Vec::new(),
                    groups: Vec::new(),
                    group_members: Vec::new(),
                    build: String::new(),
                    docs: false,
                    tool: packages
                        .iter()
                        .map(|package| {
                            (
                                word(package, "name").to_string(),
                                word(package, "version").to_string(),
                            )
                        })
                        .collect(),
                    overrides: Vec::new(),
                    fetch,
                    format: "deb",
                    dist: false,
                },
            );
        }
        Ok(())
    }

    // -----------------------------------------------------------------
    // Builds
    // -----------------------------------------------------------------

    /// The first half of a target's step: sees how far each queued build
    /// has come and publishes those that are done, without writing the
    /// index.
    fn finished_builds(
        &self,
        config: &Config,
        target: &Target,
        wanted: &BTreeMap<String, Wanted>,
        unresolved: &[Unresolved],
        done: &mut Done,
    ) -> Result<Progress, String> {
        let err = |e: ci_postgres::Error| e.to_string();
        let (format, suffix) = self.package_format(target)?;
        let (wanted, not_built) = built_here(target, wanted, unresolved, &format, &suffix);
        let building = own_builds(
            config,
            self.db
                .stage_builds(&target.repository, Stage::Building)
                .map_err(err)?,
        );
        let mut rows: BTreeMap<String, PackageBuild> = self
            .db
            .package_builds(&target.name)
            .map_err(err)?
            .into_iter()
            .map(|row| (row.package.clone(), row))
            .collect();
        let mut published: BTreeMap<String, (String, i64)> = BTreeMap::new();
        for build in building {
            if build.arch != target.place.arch {
                continue;
            }
            // A build published before stages existed does not say what
            // it was built against. The reconciler's own record of it
            // does, if this is still the build it describes.
            let row = rows.get(&build.package).filter(|row| {
                build.built_against.is_none()
                    && row.state == "published"
                    && row.version == build.version
                    && row.revision == build.revision
            });
            if let Some(row) = row {
                self.db
                    .set_built_against(
                        &target.repository,
                        &filed_as(config, &build.package),
                        &build.arch,
                        &build.version,
                        build.revision,
                        &built_against(&row.inputs),
                    )
                    .map_err(err)?;
            }
            published.insert(build.package, (build.version, build.revision));
        }
        // A package that is no longer wanted is forgotten here. What was
        // published of it stays in the repository.
        for name in rows
            .keys()
            .filter(|name| !wanted.contains_key(*name) && !not_built.contains_key(*name))
        {
            self.db
                .forget_package_build(&target.name, name)
                .map_err(err)?;
        }
        let (order, stuck) = build_order(&wanted);

        // The builds that were queued: see how far each has come,
        // and publish those that are done.
        let building: Vec<i64> = rows
            .values()
            .filter(|row| row.state == "building")
            .filter_map(|row| row.job_id)
            .collect();
        let states = self.db.job_states(&building).map_err(err)?;
        let mut unfinished = BTreeSet::new();
        let mut later = Vec::new();
        for name in &order {
            let Some(before) = rows.get(name).filter(|row| row.state == "building") else {
                continue;
            };
            let mut row = before.clone();
            let mut retry_in = None;
            let state = row.job_id.and_then(|id| states.get(&id));
            if let Some(state) = state.filter(|state| *state != "finished") {
                row.status = if state == "queued" {
                    "queued"
                } else {
                    "building"
                }
                .to_string();
                unfinished.insert(name.clone());
            } else {
                let job = match row.job_id.filter(|_| state.is_some()) {
                    Some(id) => self.db.job_status(id).map_err(err)?,
                    None => None,
                };
                match job {
                    Some(job) if job.outcome.as_deref() == Some(Outcome::Success.as_str()) => {
                        // A tool's packages have names and versions of
                        // their own; a ROS package's follow the target.
                        let tool = &wanted[name].tool;
                        let names = match tool.is_empty() {
                            true => Value::strings(
                                target
                                    .names
                                    .iter()
                                    .map(|n| n.replace("{name}", &name.replace('_', "-"))),
                            ),
                            false => Value::strings(tool.iter().map(|(name, _)| name.as_str())),
                        };
                        let mut body = vec![
                            ("job_id", Value::Int(job.id)),
                            ("package", Value::from(filed_as(config, name))),
                            ("version", Value::from(row.version.as_str())),
                            ("revision", Value::Int(row.revision)),
                            ("names", names),
                            // The builds of its dependencies that the
                            // index listed when this build was queued.
                            (
                                "built_against",
                                Value::object(
                                    built_against(&row.inputs)
                                        .split(' ')
                                        .filter_map(|part| part.split_once('='))
                                        .map(|(name, build)| (name, Value::from(build))),
                                ),
                            ),
                        ];
                        if !tool.is_empty() {
                            body.push((
                                "versions",
                                Value::Object(
                                    tool.iter()
                                        .map(|(name, version)| {
                                            (name.clone(), Value::from(version.as_str()))
                                        })
                                        .collect(),
                                ),
                            ));
                        }
                        let body = Value::object(body);
                        let result =
                            self.publish_without_index("reconciler", &target.repository, &body);
                        match result {
                            Ok(_) => {
                                // The documentation the build left, if
                                // this target builds it. Without it the
                                // package is published all the same.
                                if target.docs && tool.is_empty() {
                                    match self.take_docs(
                                        &config.rosdistro,
                                        name,
                                        &row.version,
                                        &job,
                                    ) {
                                        Ok(_) => {}
                                        Err(message) => eprintln!(
                                            "warning: the documentation of {name}: {message}"
                                        ),
                                    }
                                }
                                row.state = "published".to_string();
                                row.message.clear();
                                published.insert(name.clone(), (row.version.clone(), row.revision));
                                done.published += 1;
                            }
                            // Something of the coordinator's own went
                            // wrong. The build is fine; try again later.
                            Err(Reject(status, message)) if status >= 500 => {
                                return Err(format!(
                                    "publishing {name} for {}: {message}",
                                    target.name
                                ));
                            }
                            Err(Reject(_, message)) => {
                                row.state = "failed".to_string();
                                row.attempts += 1;
                                row.message =
                                    format!("job {} could not be published: {message}", job.id);
                            }
                        }
                    }
                    finished => {
                        row.state = "failed".to_string();
                        row.attempts += 1;
                        row.message = match &finished {
                            Some(job) => {
                                let results = self.job_results(job).unwrap_or(Value::Null);
                                let outcome = job.outcome.as_deref().unwrap_or("unknown");
                                match (word(&results, "status"), word(&results, "message")) {
                                    ("", _) => format!("job {}: {outcome}", job.id),
                                    (status, "") => format!("job {}: {status}", job.id),
                                    (status, message) => {
                                        format!("job {}: {status}: {message}", job.id)
                                    }
                                }
                            }
                            None => "the build job is gone".to_string(),
                        };
                    }
                }
                if row.state == "failed" {
                    retry_in = config.retry_delay(row.attempts);
                    row.retry_due = false;
                    done.failed += 1;
                    eprintln!(
                        "reconciler: {}: {name} failed, attempt {}: {}",
                        target.name, row.attempts, row.message
                    );
                }
            }
            self.save_build(target, Some(before), &row, retry_in, &mut later)?;
            rows.insert(name.clone(), row);
        }

        self.db
            .save_package_statuses(&target.name, &later)
            .map_err(err)?;
        Ok(Progress {
            wanted,
            not_built,
            order,
            stuck,
            rows,
            published,
            unfinished,
        })
    }

    /// The second half of a target's step, after the index is written:
    /// decides what each package needs and queues the builds that can
    /// start.
    fn queue_builds(
        &self,
        config: &Config,
        target: &Target,
        commit: &str,
        progress: Progress,
        distribution: &OnceCell<Value>,
        done: &mut Done,
    ) -> Result<usize, String> {
        let err = |e: ci_postgres::Error| e.to_string();
        let Progress {
            wanted,
            not_built,
            order,
            stuck,
            rows,
            published,
            unfinished,
        } = progress;
        let wanted = &wanted;
        // The builds of this target that are queued or running, those
        // queued below among them.
        let mut waiting = rows.values().filter(|row| row.state == "building").count();
        let mut up_to_date = BTreeSet::new();
        let mut later = Vec::new();
        for name in &order {
            if unfinished.contains(name) {
                // A build that waits in the queue was queued when all it
                // depends on was up to date. If something of that is not
                // any more, because it is being built again or failed,
                // the build would be made against what is on its way
                // out: it is taken out of the queue, and the package
                // waits as any other behind that dependency does. A
                // build that a worker has started is left to finish.
                let behind = wanted[name]
                    .depends
                    .iter()
                    .any(|dep| !up_to_date.contains(dep));
                // A tool's job is shared by the targets, and is left.
                let queued = rows
                    .get(name)
                    .filter(|row| behind && row.status == "queued" && !wanted[name].is_tool());
                if let Some((before, job_id)) = queued.and_then(|row| Some((row, row.job_id?))) {
                    if self.db.cancel_queued_job(job_id).map_err(err)? {
                        let mut row = before.clone();
                        row.state = "stale".to_string();
                        row.status = "blocked".to_string();
                        row.job_id = None;
                        waiting -= 1;
                        eprintln!(
                            "reconciler: {}: took {name} out of the queue, job {job_id}: \
                             a package it depends on is no longer up to date",
                            target.name
                        );
                        self.save_build(target, Some(before), &row, None, &mut later)?;
                    }
                }
                continue;
            }
            let package = &wanted[name];
            let before = rows.get(name);
            let mut row = before.cloned().unwrap_or_else(|| PackageBuild {
                package: name.clone(),
                state: "none".to_string(),
                status: String::new(),
                inputs: String::new(),
                version: String::new(),
                revision: 0,
                job_id: None,
                attempts: 0,
                retry_due: true,
                next_retry_at: None,
                message: String::new(),
                tool: false,
            });
            row.tool = wanted.get(name).is_some_and(Wanted::is_tool);
            without_stale_reason(&mut row);
            let retry_in = None;

            // Then decide what the package needs.
            let dependencies_ready = package.depends.iter().all(|dep| up_to_date.contains(dep));
            let inputs = if dependencies_ready {
                inputs_of(package, &published)
            } else {
                None
            };
            let Some(inputs) = inputs else {
                row.status = "blocked".to_string();
                self.save_build(target, before, &row, retry_in, &mut later)?;
                continue;
            };
            let same = row.inputs == inputs;
            if row.state == "published" && same {
                row.status = "up_to_date".to_string();
                up_to_date.insert(name.clone());
                self.save_build(target, before, &row, retry_in, &mut later)?;
                continue;
            }
            if row.state == "failed" && same {
                // Tried again when the delay after its failure is over:
                // soon a few times, and then at a longer interval. If
                // that is turned off it stays failed until its source or
                // a dependency changes, which changes the inputs.
                if !row.retry_due || config.retry_delay(row.attempts).is_none() {
                    row.status = "failed".to_string();
                    self.save_build(target, before, &row, retry_in, &mut later)?;
                    continue;
                }
            } else {
                row.attempts = 0;
            }

            // Queue a build.
            let revision = self
                .db
                .allocate_revision(
                    &target.repository,
                    &filed_as(config, name),
                    &package.version,
                )
                .map_err(err)?;
            let job_id = if package.is_tool() {
                // The jobs that built the tools it is built against.
                let against: Vec<(&str, i64)> = package
                    .depends
                    .iter()
                    .filter_map(|dep| Some((dep.as_str(), rows.get(dep)?.job_id?)))
                    .collect();
                self.tool_job(config, name, package, &against)?
            } else {
                let description = self.build_description(
                    config,
                    target,
                    commit,
                    wanted,
                    distribution,
                    name,
                    revision,
                )?;
                self.submit_internal(&target.place, &description)?
            };
            row.state = "building".to_string();
            row.status = "queued".to_string();
            row.inputs = inputs;
            row.version = package.version.clone();
            row.revision = revision;
            row.job_id = Some(job_id);
            row.message.clear();
            done.queued += 1;
            waiting += 1;
            eprintln!(
                "reconciler: {}: queued {name} {} revision {revision} as job {job_id}",
                target.name, package.version
            );
            self.save_build(target, before, &row, None, &mut later)?;
        }

        // A package that is not built here says so, and why. A build of
        // it from before stays in the repository's building stage, and
        // leaves testing when the target is next promoted.
        for (name, why) in &not_built {
            let before = rows.get(name);
            let mut row = before.cloned().unwrap_or_else(|| PackageBuild {
                package: name.clone(),
                state: "none".to_string(),
                status: String::new(),
                inputs: String::new(),
                version: String::new(),
                revision: 0,
                job_id: None,
                attempts: 0,
                retry_due: true,
                next_retry_at: None,
                message: String::new(),
                tool: false,
            });
            row.tool = wanted.get(name).is_some_and(Wanted::is_tool);
            // A build of it that is still queued or running is left to
            // finish; it is looked at again when it has.
            if row.state == "building" {
                continue;
            }
            row.status = "unsupported".to_string();
            row.message.clone_from(why);
            self.save_build(target, before, &row, None, &mut later)?;
        }

        for name in &stuck {
            let before = rows.get(name);
            let mut row = before.cloned().unwrap_or_else(|| PackageBuild {
                package: name.clone(),
                state: "none".to_string(),
                status: String::new(),
                inputs: String::new(),
                version: String::new(),
                revision: 0,
                job_id: None,
                attempts: 0,
                retry_due: true,
                next_retry_at: None,
                message: String::new(),
                tool: false,
            });
            row.tool = wanted.get(name).is_some_and(Wanted::is_tool);
            row.status = "blocked".to_string();
            row.message = CYCLE_REASON.to_string();
            self.save_build(target, before, &row, None, &mut later)?;
        }
        self.db
            .save_package_statuses(&target.name, &later)
            .map_err(err)?;
        Ok(waiting)
    }

    /// The last part of a target's step: brings its testing stage up to
    /// date, if the target has come to rest. `waiting` is how many of
    /// its builds are queued or running.
    #[allow(clippy::too_many_arguments)]
    fn promote_testing(
        &self,
        config: &Config,
        target: &Target,
        wanted: &WantedPackages,
        unresolved: &[Unresolved],
        waiting: usize,
        stage: &TargetStage,
        done: &mut Done,
    ) -> Result<(), String> {
        let err = |e: ci_postgres::Error| e.to_string();
        // The health gate counts the distribution's packages, built here
        // or not. The set holds only what is built here. The tools are
        // no distribution's, so none is among them.
        let all = wanted.len();
        let (format, suffix) = self.package_format(target)?;
        let (wanted, not_built) = built_here(target, wanted, unresolved, &format, &suffix);
        let wanted = &wanted;
        let mut promoted = false;
        let status = if stage.held {
            match stage.hold_reason.as_str() {
                "" => format!("held by {}", stage.held_by),
                reason => format!("held by {}: {reason}", stage.held_by),
            }
        } else if waiting > 0 {
            format!("waiting for {waiting} builds that are queued or running")
        } else {
            // Nothing is published or promoted while this is worked out.
            let _guard = self.publishing.lock().unwrap_or_else(|e| e.into_inner());
            let of_target = |stage: Stage| {
                self.db
                    .stage_builds(&target.repository, stage)
                    .map(|builds| {
                        // Only this distribution's own: the repository
                        // may hold another's, and the tools.
                        own_builds(config, builds)
                            .into_iter()
                            .filter(|build| build.arch == target.place.arch)
                            .collect::<Vec<_>>()
                    })
                    .map_err(err)
            };
            // A package that is no longer released is in no set, so it
            // leaves testing here.
            let building = of_target(Stage::Building)?;
            let candidates: BTreeMap<String, (String, Option<String>)> = building
                .iter()
                .filter(|build| wanted.contains_key(&build.package))
                .map(|build| {
                    (
                        build.package.clone(),
                        (
                            format!("{}-{}", build.version, build.revision),
                            build.built_against.clone(),
                        ),
                    )
                })
                .collect();
            let set = consistent_set(&candidates);
            let left_out: Vec<&str> = wanted
                .keys()
                .filter(|name| !set.contains_key(*name))
                .map(String::as_str)
                .collect();
            // A target holds a distribution's packages, or the tools.
            let what = match config.is_tools {
                true => "tools",
                false => "packages",
            };
            let holds = match left_out.len() {
                0 if !not_built.is_empty() => {
                    format!("all {} {what} that are built for this target", set.len())
                }
                0 => format!("all {} {what}", set.len()),
                n => format!(
                    "{} of {} {what}; not {}{}",
                    set.len(),
                    wanted.len(),
                    left_out[..n.min(10)].join(", "),
                    if n > 10 {
                        format!(" and {} more", n - 10)
                    } else {
                        String::new()
                    }
                ),
            };
            if let Some(refusal) = target.health_gate.refusal(all, &set) {
                format!("not promoted: {refusal} ({holds})")
            } else {
                let to = build_list(&filed_builds(
                    config,
                    building
                        .into_iter()
                        .filter(|build| set.contains_key(&build.package))
                        .collect(),
                ));
                let from = build_list(&filed_builds(config, of_target(Stage::Testing)?));
                let (change, [added, updated, removed]) =
                    difference(&target.repository, &target.place.arch, &from, &to);
                if !change.set.is_empty() || !change.remove.is_empty() {
                    let summary = format!(
                        "{}: {} added, {} updated, {} removed",
                        target.name,
                        added.len(),
                        updated.len(),
                        removed.len()
                    );
                    let record = self
                        .db
                        .apply_promotion(
                            Stage::Testing,
                            &config.rosdistro,
                            "promote",
                            "coordinator",
                            None,
                            &summary,
                            &[change],
                            None,
                        )
                        .map_err(err)?;
                    eprintln!("reconciler: promoted testing of {summary}; record {record}");
                    promoted = true;
                    done.promoted += 1;
                }
                format!("lists {holds}")
            }
        };
        if promoted || status != stage.status {
            self.db
                .save_target_stage_status(&target.name, &status, promoted)
                .map_err(err)?;
        }
        Ok(())
    }

    /// Writes a package's row if anything in it changed. A change in
    /// nothing but how the package is shown, such as from blocked to up
    /// to date, is put on `later` instead, to be written with the others
    /// of its kind in one transaction: a large rebuild makes thousands
    /// of them in a step, and they follow from the rest, so one that is
    /// lost with a crash is made again by the next step.
    fn save_build(
        &self,
        target: &Target,
        before: Option<&PackageBuild>,
        row: &PackageBuild,
        retry_in: Option<i64>,
        later: &mut Vec<PackageBuild>,
    ) -> Result<(), String> {
        if before == Some(row) && retry_in.is_none() {
            return Ok(());
        }
        let shown_only = retry_in.is_none()
            && match before {
                Some(before) => {
                    let mut same = before.clone();
                    same.status.clone_from(&row.status);
                    same.message.clone_from(&row.message);
                    same == *row
                }
                None => row.state == "none",
            };
        if shown_only {
            later.push(row.clone());
            return Ok(());
        }
        self.db
            .save_package_build(&target.name, row, retry_in)
            .map_err(|e| e.to_string())
    }

    /// The releases of the distribution, with their packages: what
    /// rosdep is given as the distribution file.
    fn distribution(wanted: &WantedPackages) -> Value {
        let mut releases: BTreeMap<&str, (&Wanted, Vec<&str>)> = BTreeMap::new();
        let mut groups: BTreeMap<&str, Vec<(String, Value)>> = BTreeMap::new();
        // The tools are no part of a ROS distribution.
        for (name, package) in wanted.iter().filter(|(_, package)| !package.is_tool()) {
            releases
                .entry(&package.repository)
                .or_insert((package, Vec::new()))
                .1
                .push(name);
            if !package.groups.is_empty() {
                groups
                    .entry(&package.repository)
                    .or_default()
                    .push((name.clone(), Value::strings(&package.groups)));
            }
        }
        Value::Array(
            releases
                .into_iter()
                .map(|(repository, (release, packages))| {
                    Value::object([
                        ("repository", Value::from(repository)),
                        ("url", Value::from(release.url.as_str())),
                        ("version", Value::from(release.version.as_str())),
                        ("tag", Value::from(release.tag.as_str())),
                        ("packages", Value::strings(packages)),
                        (
                            "groups",
                            Value::Object(groups.remove(repository).unwrap_or_default()),
                        ),
                    ])
                })
                .collect(),
        )
    }

    /// The job that builds a tool. A tool is built once and its
    /// packages serve every target, so a target takes the job another
    /// target queued for the same source and versions, built against
    /// the same builds of other tools, unless that job failed; then, or
    /// if there is none yet, one is queued.
    ///
    /// `against` names the job that built each tool this one is built
    /// against. The job says which build that is on every target alike,
    /// where the rebuild counter is each repository's own. So when a tool
    /// is built again, the tools built against it are built again too,
    /// and still once for all targets.
    fn tool_job(
        &self,
        config: &Config,
        name: &str,
        tool: &Wanted,
        against: &[(&str, i64)],
    ) -> Result<i64, String> {
        let err = |e: ci_postgres::Error| e.to_string();
        let place = config
            .tools
            .get(tool.format)
            .ok_or("there is no place to build tool packages")?;
        let mut build = format!(
            "{name} {} {} {}",
            tool.version,
            tool.sha256,
            tool.tool
                .iter()
                .map(|(name, version)| format!("{name}={version}"))
                .collect::<Vec<_>>()
                .join(",")
        );
        if !against.is_empty() {
            build.push_str(" against");
            for (dep, job) in against {
                build.push_str(&format!(" {dep}=job{job}"));
            }
        }
        if let Some(job_id) = self.db.tool_job(&build).map_err(err)? {
            let usable = self.db.job_status(job_id).map_err(err)?.is_some_and(|job| {
                job.state != "finished" || job.outcome.as_deref() == Some(Outcome::Success.as_str())
            });
            if usable {
                return Ok(job_id);
            }
        }
        let mut parameters: Vec<(&str, Value)> = tool
            .overrides
            .iter()
            .map(|(name, value)| (*name, Value::from(value.as_str())))
            .collect();
        parameters.extend([
            ("project", Value::from(name)),
            ("version", Value::from(tool.version.as_str())),
            (
                "packages",
                Value::Array(
                    tool.tool
                        .iter()
                        .map(|(name, version)| {
                            Value::object([
                                ("name", Value::from(name.as_str())),
                                ("version", Value::from(version.as_str())),
                            ])
                        })
                        .collect(),
                ),
            ),
        ]);
        // A binary is fetched by the job; a tool is built from its
        // archived source.
        let inputs = if tool.fetch.is_empty() {
            Value::Array(vec![Value::object([
                ("name", Value::from("source.tar.gz")),
                ("url", Value::from(format!("archive:{}", tool.sha256))),
            ])])
        } else {
            parameters.push((
                "fetch",
                ci_json::parse(&tool.fetch).map_err(|e| e.to_string())?,
            ));
            Value::Array(Vec::new())
        };
        let job_id =
            self.submit_internal(place, &job_with(&place.job, parameters, Some(inputs)))?;
        self.db.set_tool_job(&build, job_id).map_err(err)?;
        Ok(job_id)
    }

    /// The format of the packages a target builds, as build settings
    /// name it, and the suffix its repository gives their versions.
    fn package_format(&self, target: &Target) -> Result<(String, String), String> {
        let repository = self
            .db
            .repository(&target.repository)
            .map_err(|e| e.to_string())?
            .ok_or_else(|| format!("repository {} is gone", target.repository))?;
        let format = match repository.format.as_str() {
            "apt" => "deb".to_string(),
            other => other.to_string(),
        };
        Ok((format, repository.version_suffix))
    }

    #[allow(clippy::too_many_arguments)]
    fn build_description(
        &self,
        config: &Config,
        target: &Target,
        commit: &str,
        wanted: &BTreeMap<String, Wanted>,
        distribution: &OnceCell<Value>,
        package: &str,
        revision: i64,
    ) -> Result<Value, String> {
        let distribution = distribution.get_or_init(|| Self::distribution(wanted));
        let key = self
            .signing_key
            .as_ref()
            .ok_or("the coordinator has no signing key")?
            .public_key_armored();
        let mut parameters = vec![
            ("package", Value::from(package)),
            // For people: lists and job pages show which target a build is for.
            ("target", Value::from(target.name.as_str())),
            ("rosdistro", Value::from(config.rosdistro.as_str())),
            ("rosdistro_url", Value::from(config.rosdistro_url(commit))),
            ("revision", Value::Int(revision)),
            ("distribution", distribution.clone()),
            (
                "repositories",
                Value::Array(vec![Value::object([
                    ("url", Value::from(target.repository_url.as_str())),
                    ("key", Value::from(key)),
                ])]),
            ),
        ];
        if !target.skip_keys.is_empty() {
            parameters.push(("skip_keys", Value::strings(&target.skip_keys)));
        }
        if !target.tests {
            parameters.push(("test", Value::Bool(false)));
        }
        if target.docs && wanted[package].docs {
            parameters.push(("docs", Value::Bool(true)));
        }
        if !wanted[package].build.is_empty() {
            let build = ci_json::parse(&wanted[package].build).map_err(|e| e.to_string())?;
            parameters.push(("build", build));
        }
        let inputs = Value::Array(vec![Value::object([
            ("name", Value::from("source.tar.gz")),
            (
                "url",
                Value::from(format!("archive:{}", wanted[package].sha256)),
            ),
        ])]);
        Ok(job_with(&target.place.job, parameters, Some(inputs)))
    }

    // -----------------------------------------------------------------
    // Admin API
    // -----------------------------------------------------------------

    pub(super) fn configure_reconciler(
        &self,
        admin: &str,
        request: &mut Request<'_>,
    ) -> Result<Response, Reject> {
        let body = read_json(request)?;
        let config = Config::parse(&body).map_err(|message| Reject(400, message))?;
        if !super::is_label(&config.rosdistro) {
            return Err(reject(400, "\"rosdistro\" must be a short lower-case name"));
        }
        if !config.is_tools && body.get("tools").is_some_and(|tools| !tools.is_null()) {
            return Err(reject(
                400,
                "the tools are no distribution's: give \"tools\" in settings of their own, \
                 with \"kind\": \"tools\"",
            ));
        }
        for target in &config.targets {
            if self.db.repository(&target.repository)?.is_none() {
                return Err(Reject(
                    400,
                    format!(
                        "target {}: there is no repository named {}",
                        target.name, target.repository
                    ),
                ));
            }
        }
        // A target belongs to one distribution, or to the tools: a
        // package's builds are kept by target. A repository may be
        // shared: it files each build under whose it is. No step runs
        // meanwhile.
        let _guard = self.reconciling.lock().unwrap_or_else(|e| e.into_inner());
        let others = self
            .reconciler_configs()
            .map_err(|message| Reject(500, message))?;
        for other in others
            .iter()
            .filter(|other| other.rosdistro != config.rosdistro)
        {
            for target in &config.targets {
                if other.targets.iter().any(|t| t.name == target.name) {
                    return Err(Reject(
                        400,
                        format!(
                            "{} has a target named {} already",
                            other.rosdistro, target.name
                        ),
                    ));
                }
            }
        }
        self.db
            .set_reconciler_config(&config.rosdistro, &body.to_json())?;
        did(
            admin,
            format_args!(
                "configured the reconciler: {} from {} branch {}, {} targets{}",
                config.rosdistro,
                config.rosdistro_repository,
                config.rosdistro_branch,
                config.targets.len(),
                if config.enabled { "" } else { ", switched off" }
            ),
        );
        Ok(json_ok(Value::object([("configured", Value::Bool(true))])))
    }

    /// Where everything stands: for each distribution, the last intake
    /// and every package of every target.
    pub(super) fn reconciler_status(&self) -> Result<Response, Reject> {
        let configs = self
            .reconciler_configs()
            .map_err(|message| Reject(500, message))?;
        if configs.is_empty() {
            return Err(reject(404, "the reconciler is not configured"));
        }
        let distributions = configs
            .iter()
            .filter(|config| !config.is_tools)
            .map(|config| self.distribution_status(config))
            .collect::<Result<Vec<_>, _>>()?;
        let tools = match configs.iter().find(|config| config.is_tools) {
            Some(config) => self.distribution_status(config)?,
            None => Value::Null,
        };
        Ok(json_ok(Value::object([
            (
                "last_step_milliseconds",
                Value::Int(
                    self.reconcile_millis
                        .load(std::sync::atomic::Ordering::Relaxed) as i64,
                ),
            ),
            ("distributions", Value::Array(distributions)),
            ("tools", tools),
        ])))
    }

    fn distribution_status(&self, config: &Config) -> Result<Value, Reject> {
        let intake = match self.db.latest_intake(&config.rosdistro)? {
            Some(intake) => {
                let detail = ci_json::parse(&intake.detail).unwrap_or(Value::Null);
                Value::object([
                    ("state", Value::from(shown_state(&intake))),
                    ("commit", Value::from(intake.commit)),
                    ("check_job", Value::Int(intake.check_job)),
                    ("started_at", Value::from(intake.created_at)),
                    ("message", Value::from(word(&detail, "message"))),
                    ("problems", Value::Array(list(&detail, "problems").to_vec())),
                    (
                        "moved_tags",
                        Value::Array(list(&detail, "moved_tags").to_vec()),
                    ),
                ])
            }
            None => Value::Null,
        };
        // The tools are built from the last commit whose tools were
        // taken in, and a distribution from the last whose releases were.
        let built_from = match config.is_tools {
            true => self.db.last_done_tools_intake(&config.rosdistro)?,
            false => self.db.last_done_intake(&config.rosdistro)?,
        }
        .map_or(Value::Null, |intake| Value::from(intake.commit));
        let stages = self.db.target_stages()?;
        let mut targets = Vec::new();
        for target in &config.targets {
            let stage = stages.get(&target.name).cloned().unwrap_or_default();
            let rows = self.db.package_builds(&target.name)?;
            // A tool is not a package of the distribution: it is
            // counted by itself.
            let mut counts: BTreeMap<&str, i64> = BTreeMap::new();
            let mut tool_counts: BTreeMap<&str, i64> = BTreeMap::new();
            for row in &rows {
                let counts = match row.tool {
                    true => &mut tool_counts,
                    false => &mut counts,
                };
                *counts.entry(row.status.as_str()).or_default() += 1;
            }
            targets.push(Value::object([
                ("name", Value::from(target.name.as_str())),
                ("repository", Value::from(target.repository.as_str())),
                (
                    "testing",
                    Value::object([
                        ("status", Value::from(stage.status)),
                        ("held", Value::Bool(stage.held)),
                        ("held_by", Value::from(stage.held_by)),
                        ("hold_reason", Value::from(stage.hold_reason)),
                        (
                            "promoted_at",
                            stage.promoted_at.map_or(Value::Null, Value::from),
                        ),
                    ]),
                ),
                (
                    "counts",
                    Value::object(
                        counts
                            .into_iter()
                            .map(|(status, n)| (status, Value::Int(n))),
                    ),
                ),
                (
                    "tool_counts",
                    Value::object(
                        tool_counts
                            .into_iter()
                            .map(|(status, n)| (status, Value::Int(n))),
                    ),
                ),
                (
                    "packages",
                    Value::Array(
                        rows.iter()
                            .map(|row| {
                                Value::object([
                                    ("package", Value::from(row.package.as_str())),
                                    ("tool", Value::Bool(row.tool)),
                                    ("state", Value::from(row.status.as_str())),
                                    ("version", Value::from(row.version.as_str())),
                                    ("revision", Value::Int(row.revision)),
                                    ("job_id", row.job_id.map_or(Value::Null, Value::Int)),
                                    ("attempts", Value::Int(row.attempts)),
                                    (
                                        "next_retry_at",
                                        row.next_retry_at
                                            .as_deref()
                                            .map_or(Value::Null, Value::from),
                                    ),
                                    ("message", Value::from(row.message.as_str())),
                                ])
                            })
                            .collect(),
                    ),
                ),
            ]));
        }
        Ok(Value::object([
            ("enabled", Value::Bool(config.enabled)),
            ("rosdistro", Value::from(config.rosdistro.as_str())),
            ("intake", intake),
            ("built_from_commit", built_from),
            ("targets", Value::Array(targets)),
        ]))
    }

    /// What the site shows of each distribution the reconciler follows:
    /// its name, a summary for the overview, and the whole document with
    /// every package on every target.
    ///
    /// The tools of the build system are listed and counted apart from
    /// the packages, in the same form.
    ///
    /// In the whole document a package is a name and one entry for each
    /// target, in the order of `targets`. An entry is `null` when the
    /// target does not have the package, and otherwise a list: state,
    /// version, rebuild counter, job, message, then what the building,
    /// testing and main stages list. A stage's value is `null` when it
    /// does not list the package and `1` when it lists the same build
    /// as the stage before it.
    pub(super) fn distribution_documents(&self) -> Result<Vec<(String, Value, Value)>, String> {
        self.reconciler_configs()?
            .iter()
            .map(|config| self.distribution_document(config))
            .collect()
    }

    fn distribution_document(&self, config: &Config) -> Result<(String, Value, Value), String> {
        let err = |e: ci_postgres::Error| e.to_string();
        let intake = match self.db.latest_intake(&config.rosdistro).map_err(err)? {
            Some(intake) => {
                let detail = ci_json::parse(&intake.detail).unwrap_or(Value::Null);
                Value::object([
                    ("state", Value::from(shown_state(&intake))),
                    ("commit", Value::from(intake.commit)),
                    ("check_job", Value::Int(intake.check_job)),
                    ("started_at", Value::from(intake.created_at)),
                    ("message", Value::from(word(&detail, "message"))),
                ])
            }
            None => Value::Null,
        };
        let built_from = match config.is_tools {
            true => self.db.last_done_tools_intake(&config.rosdistro),
            false => self.db.last_done_intake(&config.rosdistro),
        }
        .map_err(err)?
        .map_or(Value::Null, |intake| Value::from(intake.commit));
        let main = self
            .db
            .last_promotion(Stage::Main, &config.rosdistro)
            .map_err(err)?
            .map_or(Value::Null, |record| {
                Value::object([
                    ("record", Value::Int(record.id)),
                    ("kind", Value::from(record.kind)),
                    ("by", Value::from(record.admin)),
                    ("at", Value::from(record.created_at)),
                    ("builds", Value::Int(record.builds)),
                ])
            });

        let stages = self.db.target_stages().map_err(err)?;
        // What each stage lists, for each repository and architecture.
        type Listed = BTreeMap<(String, String), [Option<String>; 3]>;
        let mut listed: BTreeMap<&str, Listed> = BTreeMap::new();
        let mut targets = Vec::new();
        let mut summaries = Vec::new();
        let mut packages: BTreeMap<String, Vec<Value>> = BTreeMap::new();
        // The tools are listed apart from the packages: they are part
        // of the build system and not of the distribution.
        let mut tools: BTreeMap<String, Vec<Value>> = BTreeMap::new();
        for (index, target) in config.targets.iter().enumerate() {
            if !listed.contains_key(target.repository.as_str()) {
                let mut of_repository = Listed::new();
                for (stage, arch, package, build) in
                    self.db.stage_versions(&target.repository).map_err(err)?
                {
                    // Only this distribution's own builds, by their
                    // packages' names.
                    let Some(package) = package
                        .strip_prefix(&config.rosdistro)
                        .and_then(|rest| rest.strip_prefix('.'))
                        .map(str::to_string)
                    else {
                        continue;
                    };
                    let place = match stage.as_str() {
                        "building" => 0,
                        "testing" => 1,
                        "main" => 2,
                        _ => continue,
                    };
                    of_repository.entry((arch, package)).or_default()[place] = Some(build);
                }
                listed.insert(target.repository.as_str(), of_repository);
            }
            let of_repository = &listed[target.repository.as_str()];
            let stage = stages.get(&target.name).cloned().unwrap_or_default();
            let rows = self.db.package_builds(&target.name).map_err(err)?;
            let mut counts: BTreeMap<&str, i64> = BTreeMap::new();
            let mut tool_counts: BTreeMap<&str, i64> = BTreeMap::new();
            for row in &rows {
                let counts = match row.tool {
                    true => &mut tool_counts,
                    false => &mut counts,
                };
                *counts.entry(row.status.as_str()).or_default() += 1;
                let builds = of_repository
                    .get(&(target.place.arch.clone(), row.package.clone()))
                    .cloned()
                    .unwrap_or_default();
                let mut entry = vec![
                    Value::from(row.status.as_str()),
                    Value::from(row.version.as_str()),
                    Value::Int(row.revision),
                    row.job_id.map_or(Value::Null, Value::Int),
                    Value::from(row.message.as_str()),
                ];
                let mut before: Option<&String> = None;
                for build in &builds {
                    entry.push(match build {
                        None => Value::Null,
                        Some(build) if before == Some(build) => Value::Int(1),
                        Some(build) => Value::from(build.as_str()),
                    });
                    if build.is_some() {
                        before = build.as_ref();
                    }
                }
                let entries = match row.tool {
                    true => &mut tools,
                    false => &mut packages,
                };
                let entries = entries.entry(row.package.clone()).or_default();
                entries.resize(index, Value::Null);
                entries.push(Value::Array(entry));
            }
            // How a client reads the target's repository where the site
            // is: its format and the stages that go to the store.
            let stored: Vec<&str> = Stage::ALL
                .into_iter()
                .filter(|stage| self.is_stored(*stage))
                .map(Stage::as_str)
                .collect();
            let read_as = match self.db.repository(&target.repository).map_err(err)? {
                Some(repository) if !stored.is_empty() => Value::object([
                    ("format", Value::from(repository.format.as_str())),
                    ("suite", Value::from(repository.suite.as_str())),
                    // Where it is served: under this name, and for RPM
                    // in this directory of each stage.
                    ("served_as", Value::from(repository.served_as.as_str())),
                    ("release", Value::from(repository.release.as_str())),
                    ("stages", Value::strings(stored)),
                ]),
                _ => Value::Null,
            };
            let about = || {
                vec![
                    ("name", Value::from(target.name.as_str())),
                    ("repository", Value::from(target.repository.as_str())),
                    ("read_as", read_as.clone()),
                    ("os", Value::from(target.place.os.as_str())),
                    ("arch", Value::from(target.place.arch.as_str())),
                    ("packages", Value::Int(counts.values().sum())),
                    (
                        "counts",
                        Value::object(counts.iter().map(|(status, n)| (*status, Value::Int(*n)))),
                    ),
                    ("tools", Value::Int(tool_counts.values().sum())),
                    (
                        "tool_counts",
                        Value::object(
                            tool_counts
                                .iter()
                                .map(|(status, n)| (*status, Value::Int(*n))),
                        ),
                    ),
                    (
                        "testing",
                        Value::object([
                            ("status", Value::from(stage.status.as_str())),
                            ("held", Value::Bool(stage.held)),
                            ("held_by", Value::from(stage.held_by.as_str())),
                            ("hold_reason", Value::from(stage.hold_reason.as_str())),
                            (
                                "promoted_at",
                                stage
                                    .promoted_at
                                    .as_deref()
                                    .map_or(Value::Null, Value::from),
                            ),
                        ]),
                    ),
                ]
            };
            targets.push(Value::object(about()));
            summaries.push(Value::object(about()));
        }
        let count = config.targets.len();
        let by_name = |entries: BTreeMap<String, Vec<Value>>| {
            entries
                .into_iter()
                .map(|(name, mut entries)| {
                    entries.resize(count, Value::Null);
                    Value::Array(vec![Value::from(name), Value::Array(entries)])
                })
                .collect::<Vec<Value>>()
        };
        let packages = by_name(packages);
        let tools = by_name(tools);
        let head = |targets: Vec<Value>| {
            vec![
                ("name", Value::from(config.rosdistro.as_str())),
                ("enabled", Value::Bool(config.enabled)),
                ("built_from_commit", built_from.clone()),
                ("intake", intake.clone()),
                ("main", main.clone()),
                ("targets", Value::Array(targets)),
            ]
        };
        let summary = Value::object(head(summaries));
        let mut whole = head(targets);
        whole.push(("packages", Value::Array(packages)));
        whole.push(("tools", Value::Array(tools)));
        Ok((config.rosdistro.clone(), summary, Value::object(whole)))
    }

    /// Makes the published build of a package count as out of date, so
    /// that it is built again, and with it everything that depends on it.
    pub(super) fn rebuild_package(
        &self,
        admin: &str,
        request: &mut Request<'_>,
    ) -> Result<Response, Reject> {
        let body = read_json(request)?;
        let package = str_field(&body, "package")?;
        let target = body.get("target").and_then(Value::as_str);
        let rosdistro = body.get("rosdistro").and_then(Value::as_str);
        // A target says which distribution; without one it is the
        // package on every target of the distribution that is named.
        let configs = self
            .reconciler_configs()
            .map_err(|message| Reject(500, message))?;
        let config = match target {
            Some(target) => configs
                .into_iter()
                .find(|config| {
                    config.targets.iter().any(|t| t.name == target)
                        && rosdistro.is_none_or(|name| name == config.rosdistro)
                })
                .ok_or_else(|| reject(404, "no such target"))?,
            None => self.distribution_named(rosdistro)?,
        };
        if self.db.is_tool(package)? {
            return Err(reject(
                400,
                "that is a tool of the build system: it is rebuilt for every distribution \
                 together, with the rebuild of a tool",
            ));
        }
        let mut changed = 0;
        for name in config.targets.iter().map(|t| t.name.as_str()) {
            if target.is_none_or(|target| target == name) {
                changed += self.db.mark_package_stale(package, Some(name))?;
            }
        }
        if changed == 0 {
            return Err(reject(404, "no published build of that package"));
        }
        did(
            admin,
            format_args!(
                "asked for a rebuild of {package} of {} on {changed} target(s)",
                config.rosdistro
            ),
        );
        Ok(json_ok(Value::object([(
            "targets",
            Value::Int(changed as i64),
        )])))
    }

    /// Makes the build of a tool count as out of date on every target
    /// that has it, in every distribution, so that it is built again:
    /// by one new job that the targets share, as its first build was.
    pub(super) fn rebuild_tool(
        &self,
        admin: &str,
        request: &mut Request<'_>,
    ) -> Result<Response, Reject> {
        let body = read_json(request)?;
        let tool = str_field(&body, "tool")?;
        let changed = self.db.mark_tool_stale(tool)?;
        if changed == 0 {
            return Err(reject(404, "no published build of a tool of that name"));
        }
        did(
            admin,
            format_args!("asked for a rebuild of the tool {tool} on {changed} target(s)"),
        );
        Ok(json_ok(Value::object([(
            "targets",
            Value::Int(changed as i64),
        )])))
    }

    /// Promotes main for every target of the distribution together, or
    /// sets it back; see [`Coordinator::promote_main`].
    pub(super) fn promote(
        &self,
        admin: &str,
        request: &mut Request<'_>,
    ) -> Result<Response, Reject> {
        let body = read_json(request)?;
        let config = self.distribution_named(body.get("rosdistro").and_then(Value::as_str))?;
        let places: Vec<StagePlace> = config
            .targets
            .iter()
            .map(|target| {
                (
                    target.name.clone(),
                    target.repository.clone(),
                    target.place.arch.clone(),
                )
            })
            .collect();
        self.promote_main(admin, &config.rosdistro, &places, &body)
    }

    /// Holds the testing stage of a target, so that nothing is promoted
    /// to it, or lifts the hold.
    pub(super) fn hold_testing(
        &self,
        admin: &str,
        target: &str,
        request: &mut Request<'_>,
    ) -> Result<Response, Reject> {
        let body = read_json(request)?;
        let held = body
            .get("held")
            .and_then(Value::as_bool)
            .ok_or_else(|| reject(400, "\"held\" must be true or false"))?;
        let reason = body.get("reason").and_then(Value::as_str).unwrap_or("");
        if reason.len() > 500 || reason.chars().any(char::is_control) {
            return Err(reject(400, "\"reason\" must be a line of text"));
        }
        let configs = self
            .reconciler_configs()
            .map_err(|message| Reject(500, message))?;
        let Some(config) = configs
            .iter()
            .find(|config| config.targets.iter().any(|t| t.name == target))
        else {
            return Err(reject(404, "no such target"));
        };
        self.db.hold_target_stage(
            target,
            held,
            if held { admin } else { "" },
            if held { reason } else { "" },
        )?;
        did(
            admin,
            format_args!(
                "{} the testing stage of {target} of {}",
                if held { "holds" } else { "no longer holds" },
                config.rosdistro
            ),
        );
        Ok(json_ok(Value::object([("held", Value::Bool(held))])))
    }

    /// Makes the reconciler look at a distribution's rosdistro again
    /// now, and take its commit in again even if it is the one it last
    /// looked at. Without a distribution named, it is every one.
    pub(super) fn retry_intake(
        &self,
        admin: &str,
        request: &mut Request<'_>,
    ) -> Result<Response, Reject> {
        // The call had no body before it could name a distribution.
        let body = read_json(request).unwrap_or(Value::Null);
        let rosdistro = body.get("rosdistro").and_then(Value::as_str);
        if self.db.ask_for_intake(rosdistro)? == 0 {
            return Err(match rosdistro {
                Some(name) => Reject(404, format!("there is no distribution named {name}")),
                None => reject(404, "the reconciler is not configured"),
            });
        }
        did(
            admin,
            format_args!(
                "asked the reconciler to take the rosdistro of {} in again",
                rosdistro.unwrap_or("every distribution")
            ),
        );
        Ok(json_ok(Value::object([("asked", Value::Bool(true))])))
    }

    /// Removes a distribution's settings, so that the reconciler leaves
    /// it alone. Its repositories, its builds and its records stay.
    pub(super) fn remove_distribution(&self, admin: &str, name: &str) -> Result<Response, Reject> {
        let _guard = self.reconciling.lock().unwrap_or_else(|e| e.into_inner());
        if !self.db.remove_reconciler_config(name)? {
            return Err(Reject(
                404,
                format!("there is no distribution named {name}"),
            ));
        }
        did(
            admin,
            format_args!("removed the reconciler's settings for {name}"),
        );
        Ok(json_ok(Value::object([("removed", Value::Bool(true))])))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn wanted(version: &str, depends: &[&str]) -> Wanted {
        Wanted {
            tool: Vec::new(),
            overrides: Vec::new(),
            fetch: String::new(),
            format: "",
            dist: false,
            repository: "repo".to_string(),
            version: version.to_string(),
            url: String::new(),
            tag: String::new(),
            sha256: "0".repeat(64),
            depends: depends.iter().map(|d| d.to_string()).collect(),
            test_depends: Vec::new(),
            groups: Vec::new(),
            group_members: Vec::new(),
            build: String::new(),
            docs: true,
        }
    }

    fn packages(list: &[(&str, &[&str])]) -> BTreeMap<String, Wanted> {
        list.iter()
            .map(|(name, depends)| (name.to_string(), wanted("1.0.0", depends)))
            .collect()
    }

    #[test]
    fn packages_come_after_what_they_depend_on() {
        let (order, stuck) = build_order(&packages(&[
            ("c", &["b", "a"]),
            ("a", &[]),
            ("b", &["a"]),
            ("d", &[]),
        ]));
        assert_eq!(order, ["a", "d", "b", "c"]);
        assert!(stuck.is_empty());
    }

    #[test]
    fn a_cycle_holds_back_only_what_is_behind_it() {
        let (order, stuck) = build_order(&packages(&[
            ("a", &[]),
            ("x", &["y"]),
            ("y", &["x"]),
            ("z", &["x", "a"]),
        ]));
        assert_eq!(order, ["a"]);
        assert_eq!(stuck, ["x", "y", "z"]);
    }

    #[test]
    fn inputs_change_when_a_dependency_is_published_again() {
        let package = wanted("1.0.0", &["a", "b"]);
        let mut published = BTreeMap::new();
        assert_eq!(inputs_of(&package, &published), None);
        published.insert("a".to_string(), ("2.0.0".to_string(), 1));
        published.insert("b".to_string(), ("3.0.0".to_string(), 4));
        let first = inputs_of(&package, &published).unwrap();
        assert_eq!(
            first,
            format!("1.0.0 {} a=2.0.0-1 b=3.0.0-4", "0".repeat(64))
        );
        published.insert("a".to_string(), ("2.0.0".to_string(), 2));
        assert_ne!(inputs_of(&package, &published).unwrap(), first);
        // A new version of the package itself changes them too.
        published.insert("a".to_string(), ("2.0.0".to_string(), 1));
        assert_ne!(
            inputs_of(&wanted("1.0.1", &["a", "b"]), &published).unwrap(),
            first
        );
    }

    /// Builds as `consistent_set` takes them, from (package, build,
    /// what it was built against).
    fn builds(list: &[(&str, &str, Option<&str>)]) -> BTreeMap<String, (String, Option<String>)> {
        list.iter()
            .map(|(name, build, against)| {
                (
                    name.to_string(),
                    (build.to_string(), against.map(str::to_string)),
                )
            })
            .collect()
    }

    fn names(set: &BTreeMap<String, String>) -> Vec<&str> {
        set.keys().map(String::as_str).collect()
    }

    #[test]
    fn build_settings_are_among_the_inputs_for_their_format_only() {
        let published = BTreeMap::new();
        let plain = inputs_of(&wanted("1.0.0", &[]), &published).unwrap();
        let mut set: WantedPackages = BTreeMap::new();
        let mut package = wanted("1.0.0", &[]);
        package.build =
            r#"{"deb":{"cmake_args":["-DA=ON"]},"rpm":{"compiler_flags":["-O1"]}}"#.to_string();
        set.insert("a".to_string(), package);
        set.insert("b".to_string(), wanted("1.0.0", &[]));

        let mut deb = set.clone();
        settings_for(&mut deb, "deb");
        assert_eq!(deb["a"].build, r#"{"deb":{"cmake_args":["-DA=ON"]}}"#);
        assert_eq!(
            inputs_of(&deb["a"], &published).unwrap(),
            format!(r#"{plain}+{{"deb":{{"cmake_args":["-DA=ON"]}}}}"#)
        );
        // A package without settings has the inputs it always had.
        assert_eq!(inputs_of(&deb["b"], &published).unwrap(), plain);
        // What a build was built against is still read from its inputs.
        let mut depending = deb["a"].clone();
        depending.depends = vec!["x".to_string()];
        let published = BTreeMap::from([("x".to_string(), ("2.0.0".to_string(), 3))]);
        assert_eq!(
            built_against(&inputs_of(&depending, &published).unwrap()),
            "x=2.0.0-3"
        );

        let mut rpm = set.clone();
        settings_for(&mut rpm, "rpm");
        assert_eq!(rpm["a"].build, r#"{"rpm":{"compiler_flags":["-O1"]}}"#);
        // A format with no settings is built as every package is.
        let mut other = set.clone();
        settings_for(&mut other, "conda");
        assert_eq!(other["a"].build, "");
    }

    #[test]
    fn a_tool_is_built_for_the_targets_of_its_format_and_its_versions_are_inputs() {
        let mut tool = wanted("1.1.1", &[]);
        tool.format = "deb";
        tool.tool = vec![
            ("python3-a-tool".to_string(), "1.1.1-100".to_string()),
            ("python3-a-tool-modules".to_string(), "1.1.1-1".to_string()),
        ];
        let published = BTreeMap::new();
        let inputs = inputs_of(&tool, &published).unwrap();
        // One word after the version, so that what a build was built
        // against is still read from the words after it.
        assert_eq!(inputs.split(' ').count(), 2);
        assert_eq!(built_against(&inputs), "");
        // Another Debian version is another build.
        let mut again = tool.clone();
        again.tool[0].1 = "1.1.1-101".to_string();
        assert_ne!(inputs_of(&again, &published).unwrap(), inputs);

        let all: WantedPackages = [
            ("a_tool".to_string(), tool),
            ("a_package".to_string(), wanted("1.0.0", &[])),
        ]
        .into_iter()
        .collect();
        let (deb, _) = built_here(&target(""), &all, &[], "deb", "");
        assert_eq!(deb.keys().collect::<Vec<_>>(), ["a_package", "a_tool"]);
        let (rpm, not_built) = built_here(&target(""), &all, &[], "rpm", ".el10");
        assert_eq!(rpm.keys().collect::<Vec<_>>(), ["a_package"]);
        assert!(not_built.is_empty());

        // A tool with a spec is built for the RPM targets only, and its
        // package carries the suffix of the target's repository.
        let mut macros = wanted("0.14.4", &[]);
        macros.tool = vec![("a-rpm-macros".to_string(), "0.14.4-0.1".to_string())];
        macros.overrides = vec![("spec", "Name: a-rpm-macros\n".to_string())];
        macros.format = "rpm";
        macros.dist = true;
        let mut all = all;
        all.insert("a-macros".to_string(), macros);
        let (deb, _) = built_here(&target(""), &all, &[], "deb", "resolute");
        assert_eq!(deb.keys().collect::<Vec<_>>(), ["a_package", "a_tool"]);
        let (rpm, _) = built_here(&target(""), &all, &[], "rpm", ".el10");
        assert_eq!(rpm.keys().collect::<Vec<_>>(), ["a-macros", "a_package"]);
        let built = &rpm["a-macros"];
        assert_eq!(built.tool[0].1, "0.14.4-0.1.el10");
        assert_eq!(built.overrides[1], ("dist", ".el10".to_string()));
        assert!(inputs_of(built, &published)
            .unwrap()
            .ends_with("+a-rpm-macros=0.14.4-0.1.el10"));
        // One without "%{?dist}" keeps the version its spec gives.
        all.get_mut("a-macros").unwrap().dist = false;
        let (rpm, _) = built_here(&target(""), &all, &[], "rpm", ".el10");
        assert_eq!(rpm["a-macros"].tool[0].1, "0.14.4-0.1");
        // The tools are no part of what a job is told the distribution holds.
        let distribution = Coordinator::distribution(&all);
        assert_eq!(distribution.as_array().unwrap().len(), 1);
    }

    #[test]
    fn what_a_build_was_built_against_comes_from_its_inputs() {
        let package = wanted("1.0.0", &["a", "b"]);
        let mut published = BTreeMap::new();
        published.insert("a".to_string(), ("2.0.0".to_string(), 1));
        published.insert("b".to_string(), ("3.0.0".to_string(), 4));
        let inputs = inputs_of(&package, &published).unwrap();
        assert_eq!(built_against(&inputs), "a=2.0.0-1 b=3.0.0-4");
        let alone = inputs_of(&wanted("1.0.0", &[]), &published).unwrap();
        assert_eq!(built_against(&alone), "");
    }

    #[test]
    fn a_consistent_set_holds_builds_that_belong_together() {
        // Everything built against what is there: all of it.
        let all = builds(&[
            ("low", "1.0.0-1", Some("")),
            ("mid", "1.0.0-1", Some("low=1.0.0-1")),
            ("high", "1.0.0-1", Some("low=1.0.0-1 mid=1.0.0-1")),
        ]);
        assert_eq!(names(&consistent_set(&all)), ["high", "low", "mid"]);
    }

    #[test]
    fn a_failed_rebuild_takes_its_dependents_out_of_the_set() {
        // "low" was built again. "mid" could not be built against it,
        // so what is published of "mid" was built against the "low"
        // before, and "high" was built against that "mid".
        let set = consistent_set(&builds(&[
            ("low", "1.0.0-2", Some("")),
            ("mid", "1.0.0-1", Some("low=1.0.0-1")),
            ("high", "1.0.0-1", Some("mid=1.0.0-1")),
            ("other", "1.0.0-2", Some("low=1.0.0-2")),
        ]));
        assert_eq!(names(&set), ["low", "other"]);
    }

    #[test]
    fn a_failed_new_release_keeps_the_build_before_it_in_the_set() {
        // "mid" has a new release that does not build. What is published
        // is still its last build, against the "low" that is there.
        let set = consistent_set(&builds(&[
            ("low", "1.0.0-1", Some("")),
            ("mid", "1.0.0-1", Some("low=1.0.0-1")),
            ("high", "1.0.0-1", Some("mid=1.0.0-1")),
        ]));
        assert_eq!(names(&set), ["high", "low", "mid"]);
        assert_eq!(set["mid"], "1.0.0-1");
    }

    #[test]
    fn a_build_that_does_not_say_what_it_was_built_against_is_in_no_set() {
        let set = consistent_set(&builds(&[
            ("low", "1.0.0-1", None),
            ("mid", "1.0.0-1", Some("low=1.0.0-1")),
            ("alone", "1.0.0-1", Some("")),
            // A dependency that has no build at all.
            ("lost", "1.0.0-1", Some("gone=1.0.0-1")),
            // Two builds that each claim the other: neither can be first.
            ("x", "1.0.0-1", Some("y=1.0.0-1")),
            ("y", "1.0.0-1", Some("x=1.0.0-1")),
            ("broken", "1.0.0-1", Some("no equals sign")),
        ]));
        assert_eq!(names(&set), ["alone"]);
    }

    #[test]
    fn the_health_gate_is_the_sync_criteria() {
        let gate = |json: &str| HealthGate::parse(Some(&ci_json::parse(json).unwrap()));
        let set: BTreeMap<String, String> = ["a", "b", "desktop"]
            .iter()
            .map(|name| (name.to_string(), "1.0.0-1".to_string()))
            .collect();
        assert_eq!(HealthGate::default().refusal(10, &set), None);
        assert_eq!(HealthGate::default().refusal(10, &BTreeMap::new()), None);
        let named = gate(r#"{"packages": ["desktop"], "package_count": 3}"#).unwrap();
        assert_eq!(named.refusal(10, &set), None);
        let mut without = set.clone();
        without.remove("desktop");
        assert!(named.refusal(10, &without).unwrap().contains("desktop"));
        let counted = gate(r#"{"package_count": 4}"#).unwrap();
        assert!(counted
            .refusal(10, &set)
            .unwrap()
            .contains("needs 4 packages"));
        // A share of the target's packages, rounded down as the existing
        // farm does.
        let share = gate(r#"{"package_percent": 35}"#).unwrap();
        assert_eq!(share.refusal(10, &set), None);
        assert!(share
            .refusal(12, &set)
            .unwrap()
            .contains("needs 4 packages"));
        for bad in [
            r#"{"package_percent": 101}"#,
            r#"{"package_count": -1}"#,
            r#"{"package_count": "many"}"#,
            "[]",
        ] {
            assert!(gate(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn parameters_and_inputs_are_added_to_a_job() {
        let job =
            ci_json::parse(r#"{"image": "x", "parameters": {"test": false, "package": "old"}}"#)
                .unwrap();
        let made = job_with(
            &job,
            vec![("package", Value::from("new"))],
            Some(Value::Array(Vec::new())),
        );
        let parameters = made.get("parameters").unwrap();
        assert_eq!(word(parameters, "package"), "new");
        assert_eq!(parameters.get("test").and_then(Value::as_bool), Some(false));
        assert!(made.get("inputs").is_some());
        assert_eq!(word(&made, "image"), "x");
    }

    /// A target read from its settings, with the given extra settings.
    fn target(extra: &str) -> Target {
        let settings = format!(
            r#"{{
            "rosdistro": "rolling",
            "rosdistro_repository": "https://example.invalid/rosdistro.git",
            "rosdistro_branch": "main",
            "rosdistro_files": "https://raw.example.invalid/rosdistro",
            "check": {{"pool": "release", "os": "linux", "arch": "amd64", "job": {{}}}},
            "archive": {{"pool": "release", "os": "linux", "arch": "amd64", "job": {{}}}},
            "targets": [{{"name": "rhel", "pool": "release", "os": "linux", "arch": "amd64",
                         "job": {{}}, "repository": "r", "repository_url": "http://x/r",
                         "platform": {{"os": "rhel", "version": "10"}},
                         "names": ["ros-rolling-{{name}}"]{extra}}}]
        }}"#
        );
        Config::parse(&ci_json::parse(&settings).unwrap())
            .unwrap()
            .targets
            .remove(0)
    }

    fn unresolved(package: &str, key: &str, test_only: bool) -> Unresolved {
        Unresolved {
            package: package.to_string(),
            os: "rhel".to_string(),
            version: "10".to_string(),
            key: key.to_string(),
            test_only,
        }
    }

    #[test]
    fn a_reason_for_another_status_does_not_outlive_it() {
        let row = |state: &str, status: &str, message: &str| {
            let mut row = PackageBuild {
                package: "a".to_string(),
                state: state.to_string(),
                status: status.to_string(),
                inputs: String::new(),
                version: String::new(),
                revision: 0,
                job_id: None,
                attempts: 0,
                retry_due: true,
                next_retry_at: None,
                message: message.to_string(),
                tool: false,
            };
            without_stale_reason(&mut row);
            row.message
        };
        let not_built = "it depends on b, which is not built for this target";
        // Why its last build failed stands, whatever its status is now.
        assert_eq!(
            row("failed", "failed", "job 7: build_failed"),
            "job 7: build_failed"
        );
        assert_eq!(
            row("failed", "blocked", "job 7: build_failed"),
            "job 7: build_failed"
        );
        // Why it was not built here, or was held by a cycle, does not.
        assert_eq!(row("none", "unsupported", not_built), "");
        assert_eq!(row("published", "unsupported", not_built), "");
        assert_eq!(row("failed", "unsupported", not_built), "");
        assert_eq!(row("none", "blocked", CYCLE_REASON), "");
        assert_eq!(row("failed", "blocked", CYCLE_REASON), "");
        // Nor does one that an earlier version of this left behind.
        assert_eq!(row("none", "blocked", not_built), "");
        assert_eq!(row("published", "up_to_date", not_built), "");
    }

    #[test]
    fn a_package_waits_for_the_members_of_a_group_that_are_built_for_the_target() {
        let mut wanted = packages(&[
            ("rmw", &[]),
            ("fast", &["rmw"]),
            ("connext", &["rmw"]),
            ("implementation", &["rmw"]),
            ("above", &["implementation"]),
        ]);
        wanted.get_mut("implementation").unwrap().group_members =
            vec!["connext".to_string(), "fast".to_string()];
        wanted.get_mut("implementation").unwrap().build =
            r#"{"rpm":{"cmake_args":["-DA=ON"]}}"#.to_string();
        let found = [unresolved("connext", "rti-connext-dds", false)];

        // Where every member is built, it waits for every member.
        let (here, not_built) = built_here(&target(""), &wanted, &found, "rpm", "");
        assert!(not_built.is_empty());
        assert_eq!(here["implementation"].depends, ["connext", "fast", "rmw"]);
        assert_eq!(
            here["implementation"].build,
            r#"{"rpm":{"cmake_args":["-DA=ON"]}}"#
        );

        // Where one is not built, it waits for the others and is built
        // all the same, and so is what depends on it.
        let lenient = target(r#", "unresolved_keys": "unsupported""#);
        let (here, not_built) = built_here(&lenient, &wanted, &found, "deb", "");
        assert_eq!(not_built.keys().collect::<Vec<_>>(), ["connext"]);
        assert_eq!(here["implementation"].depends, ["fast", "rmw"]);
        assert_eq!(here["implementation"].build, "");
        assert!(here.contains_key("above") && !here.contains_key("connext"));
        let (order, stuck) = build_order(&here);
        assert!(stuck.is_empty());
        let place = |name: &str| order.iter().position(|package| package == name).unwrap();
        assert!(
            place("fast") < place("implementation") && place("implementation") < place("above")
        );
    }

    #[test]
    fn a_package_with_a_key_that_does_not_resolve_is_not_built_and_nor_is_what_needs_it() {
        let mut wanted = packages(&[
            ("base", &[]),
            ("vendor", &["base"]),
            ("uses_vendor", &["vendor"]),
            ("uses_that", &["uses_vendor"]),
            ("tested", &["base"]),
            ("other", &["base"]),
        ]);
        wanted.get_mut("other").unwrap().test_depends = vec!["tested".to_string()];
        let found = [
            unresolved("vendor", "libfoo-dev", false),
            unresolved("vendor", "libbar-dev", false),
            unresolved("tested", "python3-only-for-tests", true),
            // Of another platform, and of a package that is not released.
            Unresolved {
                os: "ubuntu".to_string(),
                ..unresolved("base", "libfoo-dev", false)
            },
            unresolved("gone", "libfoo-dev", false),
        ];
        let names = |not_built: &BTreeMap<String, String>| -> Vec<String> {
            not_built.keys().cloned().collect()
        };

        // A target that must build everything is told nothing of this:
        // the release check fails for it.
        let strict = target("");
        assert!(not_built(&strict, &waits_for(&strict, &wanted), &found).is_empty());

        // Without tests, what only tests need holds nothing back.
        let lenient = target(r#", "unresolved_keys": "unsupported", "tests": false"#);
        let set = not_built(&lenient, &waits_for(&lenient, &wanted), &found);
        assert_eq!(names(&set), ["uses_that", "uses_vendor", "vendor"]);
        assert_eq!(
            set["vendor"],
            "the rosdep keys libbar-dev, libfoo-dev have no package on rhel 10"
        );
        assert_eq!(
            set["uses_that"],
            "it depends on uses_vendor, which is not built for this target"
        );

        // With tests, a package whose tests cannot be run is not built,
        // and nor is one whose tests need it.
        let tested = target(r#", "unresolved_keys": "unsupported""#);
        let set = not_built(&tested, &waits_for(&tested, &wanted), &found);
        assert_eq!(
            names(&set),
            ["other", "tested", "uses_that", "uses_vendor", "vendor"]
        );
        assert_eq!(
            set["tested"],
            "the rosdep key python3-only-for-tests has no package on rhel 10"
        );

        // A key the target is told to leave out counts for nothing.
        let skipping = target(
            r#", "unresolved_keys": "unsupported", "tests": false,
                "skip_keys": ["libfoo-dev", "libbar-dev"]"#,
        );
        assert!(not_built(&skipping, &waits_for(&skipping, &wanted), &found).is_empty());
    }

    #[test]
    fn a_configuration_is_checked() {
        let good = r#"{
            "rosdistro": "rolling",
            "rosdistro_repository": "https://example.invalid/rosdistro.git",
            "rosdistro_branch": "main",
            "rosdistro_files": "https://raw.example.invalid/rosdistro",
            "check": {"pool": "pull-request", "os": "linux", "arch": "amd64", "job": {}},
            "archive": {"pool": "release", "os": "linux", "arch": "amd64", "job": {}},
            "targets": [{"name": "ubuntu", "pool": "release", "os": "linux", "arch": "amd64",
                         "job": {}, "repository": "r", "repository_url": "http://x/r",
                         "platform": {"os": "ubuntu", "version": "resolute"},
                         "names": ["ros-rolling-{name}"]}]
        }"#;
        let config = Config::parse(&ci_json::parse(good).unwrap()).unwrap();
        assert!(config.enabled);
        assert_eq!(config.build_retries, 2);
        // Two retries soon, with a delay that doubles, and then one a day.
        let delays: Vec<_> = (1..=5).map(|n| config.retry_delay(n)).collect();
        let day = Some(86_400);
        assert_eq!(delays, [Some(600), Some(1200), day, day, day]);
        let never = Config {
            failed_retry_seconds: 0,
            build_retries: 1,
            ..Config::parse(&ci_json::parse(good).unwrap()).unwrap()
        };
        assert_eq!(never.retry_delay(1), Some(600));
        assert_eq!(never.retry_delay(2), None);
        assert_eq!(
            config.rosdistro_url("abc"),
            "https://raw.example.invalid/rosdistro/abc"
        );
        for (from, to) in [
            (r#""rosdistro": "rolling","#, ""),
            (r#""names": ["ros-rolling-{name}"]"#, r#""names": []"#),
            (r#""pool": "pull-request""#, r#""pool": "Pull Request""#),
            (
                r#""names": ["ros-rolling-{name}"]"#,
                r#""names": ["ros-rolling-{name}"], "unresolved_keys": "skip""#,
            ),
        ] {
            let bad = good.replace(from, to);
            assert_ne!(bad, good);
            assert!(
                Config::parse(&ci_json::parse(&bad).unwrap()).is_err(),
                "{from}"
            );
        }
    }
}
