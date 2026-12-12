// Copyright 2026 The ros2ci authors
// SPDX-License-Identifier: Apache-2.0

//! Package repositories in the admin API, and the read-only listener
//! that serves them.
//!
//! Publishing is a separate step from building: a job that succeeded is
//! named in a publish call, with what it was supposed to build. The
//! check of what the job actually built against that, and the writing
//! of the index, are in `crate::repo`.
//!
//! A build is published into the building stage. The reconciler moves
//! consistent sets of builds on to testing; a person moves what testing
//! lists on to main, and can set main back to what it was. Each of
//! those changes a stage's list in the database and then writes its
//! index. A build's files are removed once no stage lists it and no
//! record kept for setting main back does.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::io;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use ci_http::server::{path_segments, Request, Response};
use ci_json::Value;
use ci_openpgp::SigningKey;
use ci_protocol::Outcome;

use ci_crypto::{hex_encode, sha256};

use super::{did, int_field, is_label, json_ok, read_json, reject, str_field, Coordinator, Reject};
use crate::db::{PublishedBuild, StageChange};
use crate::repo::{self, Build, Format, Repository, Stage};

/// What a job calls its description of the packages it built.
const METADATA_ARTIFACT: &str = "repo-metadata.json";

/// Largest description read. The file lists of a large package are long.
const MAX_METADATA: u64 = 256 * 1024 * 1024;

/// A ROS package name, which also names a directory in the repository.
fn is_package_name(text: &str) -> bool {
    !text.is_empty()
        && text.len() <= 128
        && text
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
}

/// The name of a tool, which is a Python project's and may have dashes
/// where a ROS package's may not. It also names a directory.
fn is_tool_name(text: &str) -> bool {
    !text.starts_with('-') && !text.is_empty() && is_package_name(&text.replace('-', "_"))
}

/// What a build in a repository is filed under: a package's or a tool's
/// name, or that with whose it is before a dot, as `rolling.rclcpp` or
/// `tools.rosdep`. A repository holds the packages of several
/// distributions and the tools, and two distributions have packages of
/// the same name. It also names a directory.
fn is_build_label(text: &str, tool: bool) -> bool {
    let named = |name: &str| match tool {
        true => is_tool_name(name),
        false => is_package_name(name),
    };
    match text.split_once('.') {
        Some((owner, name)) => is_package_name(owner) && named(name),
        None => named(text),
    }
}

/// The builds of a list that are one owner's: those filed under its
/// name. Another owner's are not its to promote or to take away.
pub(super) fn of_owner(list: BuildList, owner: &str) -> BuildList {
    let prefix = format!("{owner}.");
    list.into_iter()
        .filter(|((_, package), _)| package.starts_with(&prefix))
        .collect()
}

/// An upstream version, or the suffix that follows the rebuild counter.
fn is_version_text(text: &str) -> bool {
    text.len() <= 64
        && text
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || ".+~".contains(c))
}

/// A package's version as its format writes it whole, with the part
/// after the dash that an upstream version alone does not have.
fn is_whole_version(text: &str) -> bool {
    text.starts_with(|c: char| c.is_ascii_digit())
        && text.len() <= 64
        && text
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || ".+~-".contains(c))
}

/// The name of a binary or source package in either format.
fn is_binary_name(text: &str) -> bool {
    !text.is_empty()
        && text.len() <= 128
        && text
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "+-._".contains(c))
}

/// What a build was built against, as it is stored: `name=version-counter`
/// for each dependency, in the order of the names, separated by blanks.
/// The request gives it as an object of names and builds.
fn built_against_text(value: &Value) -> Result<String, Reject> {
    let members = value
        .as_object()
        .ok_or_else(|| reject(400, "\"built_against\" must be an object"))?;
    let mut parts = BTreeSet::new();
    for (name, build) in members {
        let build = build.as_str().unwrap_or("");
        let counted = build.rsplit_once('-').is_some_and(|(version, counter)| {
            !version.is_empty() && is_version_text(version) && counter.parse::<u32>().is_ok()
        });
        // A tool may be among them, and a tool's name may have dashes.
        if !is_tool_name(name) || !counted {
            return Err(reject(
                400,
                "\"built_against\" must give a version and rebuild counter for each package",
            ));
        }
        parts.insert(format!("{name}={build}"));
    }
    Ok(parts.into_iter().collect::<Vec<_>>().join(" "))
}

/// The builds of a list, by architecture and package.
pub(super) type BuildList = BTreeMap<(String, String), (String, i64)>;

pub(super) fn build_list(builds: &[PublishedBuild]) -> BuildList {
    builds
        .iter()
        .map(|build| {
            (
                (build.arch.clone(), build.package.clone()),
                (build.version.clone(), build.revision),
            )
        })
        .collect()
}

/// Where a promotion of main applies: a target's name, its repository
/// and its architecture.
pub(super) type Place = (String, String, String);

/// What turns the list `from` into the list `to`, for one architecture
/// of a repository: the change to make, and the same as text for a
/// person, as (added, updated, removed).
pub(super) type Difference = (StageChange, [Vec<String>; 3]);

pub(super) fn difference(
    repository: &str,
    arch: &str,
    from: &BuildList,
    to: &BuildList,
) -> Difference {
    let of_arch = |list: &'_ BuildList| -> BTreeMap<String, (String, i64)> {
        list.iter()
            .filter(|((a, _), _)| a == arch)
            .map(|((_, package), build)| (package.clone(), build.clone()))
            .collect()
    };
    let (from, to) = (of_arch(from), of_arch(to));
    let mut change = StageChange {
        repository: repository.to_string(),
        arch: arch.to_string(),
        remove: Vec::new(),
        set: Vec::new(),
    };
    let [mut added, mut updated, mut removed] = [Vec::new(), Vec::new(), Vec::new()];
    for (package, (version, revision)) in &to {
        match from.get(package) {
            Some(before) if before == &(version.clone(), *revision) => continue,
            Some((old_version, old_revision)) => updated.push(format!(
                "{package} {old_version}-{old_revision} -> {version}-{revision}"
            )),
            None => added.push(format!("{package} {version}-{revision}")),
        }
        change
            .set
            .push((package.clone(), version.clone(), *revision));
    }
    for (package, (version, revision)) in &from {
        if !to.contains_key(package) {
            removed.push(format!("{package} {version}-{revision}"));
            change.remove.push(package.clone());
        }
    }
    (change, [added, updated, removed])
}

fn seconds_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// Puts a job's artifact at a path in a repository. A hard link where
/// the two are on one filesystem, which costs no space; a copy otherwise.
pub(super) fn place(source: &Path, target: &Path) -> io::Result<()> {
    if let Some(parent) = target.parent() {
        fs::create_dir_all(parent)?;
    }
    let name = target.file_name().unwrap_or_default().to_string_lossy();
    let temporary = target.with_file_name(format!(".placing-{name}"));
    let _ = fs::remove_file(&temporary);
    if fs::hard_link(source, &temporary).is_err() {
        fs::copy(source, &temporary)?;
    }
    fs::rename(&temporary, target)?;
    // Renaming one name of a file onto another name of the same file
    // does nothing and leaves both. That is the case when a build is
    // published a second time.
    let _ = fs::remove_file(&temporary);
    Ok(())
}

impl Coordinator {
    fn signing_key(&self) -> Result<&SigningKey, Reject> {
        self.signing_key.as_ref().ok_or_else(|| {
            reject(
                409,
                "the coordinator was started without --signing-key, so it cannot publish",
            )
        })
    }

    /// The directory that holds every repository, each under the name
    /// it is served as.
    fn repositories_dir(&self) -> PathBuf {
        self.settings.data_dir.join("repos")
    }

    fn load_repository(&self, name: &str) -> Result<Repository, Reject> {
        if !is_label(name) {
            return Err(reject(404, "no such repository"));
        }
        self.db
            .repository(name)?
            .ok_or_else(|| reject(404, "no such repository"))
    }

    /// Writes the index of every stage of a repository whose list
    /// changed since it was last written, and then removes the files of
    /// the builds that nothing lists any more. The caller holds the
    /// lock on publishing. Returns how many indexes it wrote.
    fn write_repository(&self, repository: &Repository) -> Result<usize, Reject> {
        let name = repository.name.as_str();
        let stages = self.db.stale_stages(name)?;
        if !stages.is_empty() {
            self.write_stages(repository, &stages)?;
        }
        if self.settings.stored_stages.is_empty() || self.publisher.is_none() {
            return Ok(stages.len());
        }
        // Builds read the building stage. If they read it from the
        // store, nothing may go on until the store has it.
        let building_behind = || -> Result<bool, Reject> {
            Ok(self.is_stored(Stage::Building)
                && self.db.unstored_stages(name)?.contains(&Stage::Building))
        };
        // With nothing newly written, the other stages are left to the
        // publisher, which tries again at its own pace.
        if stages.is_empty() && !building_behind()? {
            return Ok(0);
        }
        if let Err(message) = self.store_repository(repository) {
            if building_behind()? {
                return Err(Reject(
                    502,
                    format!("{message}. The change itself is made, and storing it is tried again"),
                ));
            }
            eprintln!("warning: {message}; it is tried again");
        }
        Ok(stages.len())
    }

    /// Writes the index of each of these stages on disk, and removes
    /// the files of the builds that nothing lists any more.
    fn write_stages(&self, repository: &Repository, stages: &[Stage]) -> Result<(), Reject> {
        let name = repository.name.as_str();
        let root = repository.files_root(&self.repositories_dir());
        for stage in stages {
            let files = self.db.stage_files(name, *stage)?;
            repo::write_stage_index(
                &root,
                &repository.stage_root(&self.repositories_dir(), *stage),
                repository,
                &files,
                self.signing_key()?,
                seconds_now(),
            )?;
            self.db.stage_written(name, *stage)?;
        }
        // A repository from before there were stages has an index at its
        // root, which nothing writes any more.
        repo::remove_index_without_stages(&root, repository)?;
        // Only now: until every stage's new index is in place, an old
        // one still names these files.
        for path in self
            .db
            .sweep_repository(name, self.settings.main_records_kept)?
        {
            let path = root.join(path);
            let _ = fs::remove_file(&path);
            // And the build's own directory, and its package's, once
            // they are empty. Never the directory the stages link to.
            for directory in path.ancestors().skip(1).take(2) {
                if directory.file_name().is_some_and(|n| n == "Packages")
                    || fs::remove_dir(directory).is_err()
                {
                    break;
                }
            }
        }
        self.db.garbage_removed(name)?;
        Ok(())
    }

    /// Writes the indexes of a repository that are out of date. Returns
    /// how many it wrote.
    pub(super) fn write_stale_index(&self, name: &str) -> Result<usize, Reject> {
        let _guard = self.publishing.lock().unwrap_or_else(|e| e.into_inner());
        self.write_repository(&self.load_repository(name)?)
    }

    /// Writes every index that is out of date. For start-up: a
    /// coordinator that stopped between changing a stage's list and
    /// writing its index left one behind.
    pub fn write_stale_indexes(&self) -> Result<(), String> {
        if self.signing_key.is_none() {
            return Ok(());
        }
        for name in self.db.stale_repositories().map_err(|e| e.to_string())? {
            match self.write_stale_index(&name) {
                Ok(written) => {
                    eprintln!("wrote {written} indexes of {name}, which were out of date")
                }
                // The store failing does not keep the coordinator from
                // starting.
                Err(Reject(502, message)) => eprintln!("warning: {message}"),
                Err(Reject(_, message)) => return Err(format!("the index of {name}: {message}")),
            }
        }
        Ok(())
    }

    pub(super) fn create_repository(
        &self,
        admin: &str,
        request: &mut Request<'_>,
    ) -> Result<Response, Reject> {
        self.signing_key()?;
        let body = read_json(request)?;
        let name = str_field(&body, "name")?;
        let format = Format::parse(str_field(&body, "format")?)
            .ok_or_else(|| reject(400, "\"format\" must be \"apt\" or \"rpm\""))?;
        let suite = body.get("suite").and_then(Value::as_str).unwrap_or("");
        let version_suffix = str_field(&body, "version_suffix")?;
        let architectures: Vec<String> = body
            .get("architectures")
            .and_then(Value::as_array)
            .map(|list| {
                list.iter()
                    .filter_map(Value::as_str)
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_default();
        let source_arch = str_field(&body, "source_arch")?;
        if !is_label(name) {
            return Err(reject(400, "\"name\" must be a short lower-case name"));
        }
        match format {
            Format::Apt if !is_label(suite) => {
                return Err(reject(400, "an apt repository needs a \"suite\""))
            }
            Format::Rpm if !suite.is_empty() => {
                return Err(reject(400, "an RPM repository has no \"suite\""))
            }
            _ => {}
        }
        if version_suffix.is_empty() || !is_version_text(version_suffix) {
            return Err(reject(400, "\"version_suffix\" is not usable in a version"));
        }
        if architectures.is_empty()
            || architectures
                .iter()
                .any(|arch| repo::format_arch(format, arch).is_none())
        {
            return Err(reject(
                400,
                "\"architectures\" must list one or more of amd64 and arm64",
            ));
        }
        if !architectures.iter().any(|arch| arch == source_arch) {
            return Err(reject(
                400,
                "\"source_arch\" must be one of the architectures",
            ));
        }
        // The name it is served under, which several repositories may
        // share, each for one release of an operating system; and for
        // RPM the directory of its release.
        let served_as = body
            .get("served_as")
            .and_then(Value::as_str)
            .unwrap_or(name);
        if !is_label(served_as) {
            return Err(reject(400, "\"served_as\" must be a short lower-case name"));
        }
        let release = body.get("release").and_then(Value::as_str).unwrap_or("");
        let release_named = release.len() <= 16
            && release
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '.')
            && !release.starts_with('.')
            && !["building", "testing", "main", "pool", "dists"].contains(&release);
        match format {
            Format::Apt if !release.is_empty() => {
                return Err(reject(
                    400,
                    "an apt repository has no \"release\": its suite is its release",
                ))
            }
            Format::Rpm if !release_named => {
                return Err(reject(
                    400,
                    "\"release\" must be a short name of digits, lower-case letters and dots",
                ))
            }
            _ => {}
        }
        let repository = Repository {
            name: name.to_string(),
            format,
            suite: suite.to_string(),
            version_suffix: version_suffix.to_string(),
            architectures,
            source_arch: source_arch.to_string(),
            served_as: served_as.to_string(),
            release: release.to_string(),
        };
        let _guard = self.publishing.lock().unwrap_or_else(|e| e.into_inner());
        // What is served under one name is one repository to a client:
        // of one format, with one release in each place.
        for other in self.db.repositories_served_as(served_as)? {
            if other.name == name {
                continue;
            }
            let clash = if other.format != format {
                Some(format!("is {}", other.format.as_str()))
            } else if format == Format::Apt && other.suite == suite {
                Some(format!("has the suite {suite}"))
            } else if format == Format::Apt && other.version_suffix == version_suffix {
                // The files of the suites are in one pool, told apart
                // by the suffix.
                Some(format!("has the version suffix {version_suffix}"))
            } else if format == Format::Rpm && (release.is_empty() || other.release.is_empty()) {
                Some("is served there too, and each then needs a \"release\"".to_string())
            } else if format == Format::Rpm && other.release == release {
                Some(format!("has the release {release}"))
            } else {
                None
            };
            if let Some(clash) = clash {
                return Err(Reject(
                    409,
                    format!(
                        "{}, which is served as {served_as} already, {clash}",
                        other.name
                    ),
                ));
            }
        }
        if !self.db.create_repository(&repository)? {
            return Err(reject(409, "a repository of that name exists"));
        }
        // An empty repository is a valid one: clients can use each of
        // its stages at once.
        self.write_repository(&repository)?;
        did(
            admin,
            format_args!("created {} repository {name}", format.as_str()),
        );
        Ok(Response::json(
            201,
            Value::object([("name", Value::from(name))]).to_json(),
        ))
    }

    pub(super) fn repository_status(&self, name: &str) -> Result<Response, Reject> {
        let repository = self.load_repository(name)?;
        let builds = self.db.stage_builds(name, Stage::Building)?;
        let mut stages = Vec::new();
        for stage in [Stage::Testing, Stage::Main] {
            stages.push((
                stage.as_str(),
                Value::Int(self.db.stage_builds(name, stage)?.len() as i64),
            ));
        }
        let key = self.signing_key.as_ref();
        Ok(json_ok(Value::object([
            ("name", Value::from(repository.name)),
            ("format", Value::from(repository.format.as_str())),
            ("suite", Value::from(repository.suite)),
            ("version_suffix", Value::from(repository.version_suffix)),
            ("architectures", Value::strings(&repository.architectures)),
            ("source_arch", Value::from(repository.source_arch)),
            ("served_as", Value::from(repository.served_as.as_str())),
            ("release", Value::from(repository.release.as_str())),
            (
                "key_fingerprint",
                key.map_or(Value::Null, |k| Value::from(k.fingerprint_hex())),
            ),
            (
                "public_key",
                key.map_or(Value::Null, |k| Value::from(k.public_key_armored())),
            ),
            // How many builds the other two stages list. What they are
            // is asked for by stage.
            ("stages", Value::object(stages)),
            // What the building stage lists.
            ("builds", builds_json(builds)),
        ])))
    }

    /// What one stage of a repository lists.
    pub(super) fn stage_status(&self, name: &str, stage: &str) -> Result<Response, Reject> {
        self.load_repository(name)?;
        let stage = Stage::parse(stage).ok_or_else(|| reject(404, "no such stage"))?;
        Ok(json_ok(Value::object([
            ("repository", Value::from(name)),
            ("stage", Value::from(stage.as_str())),
            ("builds", builds_json(self.db.stage_builds(name, stage)?)),
        ])))
    }

    /// Hands out the rebuild counter for the next build of a version of
    /// a package. The submitter gives it to the build as its revision.
    pub(super) fn allocate_revision(
        &self,
        admin: &str,
        name: &str,
        request: &mut Request<'_>,
    ) -> Result<Response, Reject> {
        let repository = self.load_repository(name)?;
        let body = read_json(request)?;
        let package = str_field(&body, "package")?;
        let version = str_field(&body, "version")?;
        if !is_build_label(package, true) || version.is_empty() || !is_version_text(version) {
            return Err(reject(400, "\"package\" or \"version\" is malformed"));
        }
        let revision = self.db.allocate_revision(name, package, version)?;
        did(
            admin,
            format_args!("{name}: {package} {version} gets revision {revision}"),
        );
        Ok(json_ok(Value::object([
            ("revision", Value::Int(revision)),
            (
                "package_version",
                Value::from(format!("{version}-{revision}{}", repository.version_suffix)),
            ),
        ])))
    }

    /// Publishes the packages a finished job built.
    pub(super) fn publish(
        &self,
        admin: &str,
        name: &str,
        request: &mut Request<'_>,
    ) -> Result<Response, Reject> {
        let body = read_json(request)?;
        self.publish_build(admin, name, &body)
    }

    /// Publishes the packages a finished job built, from the body of a
    /// publish call, and writes the repository's index.
    pub(super) fn publish_build(
        &self,
        admin: &str,
        name: &str,
        body: &Value,
    ) -> Result<Response, Reject> {
        let response = self.publish_without_index(admin, name, body)?;
        self.write_stale_index(name)?;
        Ok(response)
    }

    /// Publishes the packages a finished job built into the building
    /// stage, and leaves the index as it is: clients do not see the build until the index is written
    /// with [`Coordinator::write_stale_index`]. The reconciler publishes
    /// every build that finished since its last step this way and then
    /// writes the index once. Writing it costs as much as the repository
    /// is large, whatever changed.
    pub(super) fn publish_without_index(
        &self,
        admin: &str,
        name: &str,
        body: &Value,
    ) -> Result<Response, Reject> {
        self.signing_key()?;
        let repository = self.load_repository(name)?;
        let job_id = int_field(body, "job_id")?;
        let package = str_field(body, "package")?;
        let version = str_field(body, "version")?;
        let revision = int_field(body, "revision")?;
        let names: Vec<String> = body
            .get("names")
            .and_then(Value::as_array)
            .map(|list| {
                list.iter()
                    .filter_map(Value::as_str)
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_default();
        // What the build was built against, if the caller knows. Without
        // it the build is never promoted, because nothing says which
        // builds it belongs beside.
        let built_against = body
            .get("built_against")
            .filter(|value| !value.is_null())
            .map(built_against_text)
            .transpose()?;
        // Packages with versions of their own are a tool's, and a tool
        // is named as its project is.
        let named = match body.get("versions") {
            None | Some(Value::Null) => is_build_label(package, false),
            Some(_) => is_build_label(package, true),
        };
        if !named || version.is_empty() || !is_version_text(version) {
            return Err(reject(400, "\"package\" or \"version\" is malformed"));
        }
        // For packages that carry versions of their own: each name with
        // its version, whole. The rebuild counter still tells this
        // build from another of the same packages.
        let own_versions: Option<Vec<(String, String)>> = match body.get("versions") {
            None | Some(Value::Null) => None,
            Some(given) => Some(
                given
                    .as_object()
                    .ok_or_else(|| reject(400, "\"versions\" must give a version for each name"))?
                    .iter()
                    .map(|(of, version)| {
                        version
                            .as_str()
                            .filter(|text| is_whole_version(text))
                            .map(|text| (of.clone(), text.to_string()))
                            .ok_or_else(|| {
                                reject(400, "\"versions\" must give a version for each name")
                            })
                    })
                    .collect::<Result<_, _>>()?,
            ),
        };
        if let Some(own) = &own_versions {
            let named = |name: &String| own.iter().filter(|(of, _)| of == name).count() == 1;
            if own.len() != names.len() || !names.iter().all(named) {
                return Err(reject(
                    400,
                    "\"versions\" must give a version for each name, and for nothing else",
                ));
            }
        }
        if names.is_empty() || !names.iter().all(|n| is_binary_name(n)) {
            return Err(reject(
                400,
                "\"names\" must list the package names this build may publish",
            ));
        }

        let job = self
            .db
            .job_status(job_id)?
            .ok_or_else(|| reject(404, "no such job"))?;
        if job.state != "finished" || job.outcome.as_deref() != Some(Outcome::Success.as_str()) {
            return Err(Reject(
                409,
                format!("job {job_id} has not succeeded, so there is nothing to publish"),
            ));
        }
        if !repository.architectures.contains(&job.arch) {
            return Err(Reject(
                400,
                format!("this repository holds nothing for {}", job.arch),
            ));
        }

        let _guard = self.publishing.lock().unwrap_or_else(|e| e.into_inner());

        // The rebuild counter must be one this repository handed out.
        let allocated = self.db.allocated_revision(name, package, version)?;
        if revision < 1 || allocated.is_none_or(|highest| revision > highest) {
            return Err(Reject(
                409,
                format!("revision {revision} of {package} {version} was never handed out"),
            ));
        }

        // A build that is stored is never replaced by another job's: a
        // stage may list it, and its index names the files by their
        // hashes.
        let same_job =
            |build: &PublishedBuild| build.job_id == job_id && build.attempt == job.attempt;
        if let Some(stored) = self
            .db
            .stored_build(name, package, &job.arch, version, revision)?
        {
            if !same_job(&stored) {
                return Err(Reject(
                    409,
                    format!(
                        "revision {revision} of {package} {version} is published for {} already, from job {}",
                        job.arch, stored.job_id
                    ),
                ));
            }
        }
        let artifact_dir = self.artifact_dir(job_id, job.attempt);
        let described = job
            .artifacts
            .iter()
            .find(|a| a.path == METADATA_ARTIFACT)
            .ok_or_else(|| {
                Reject(
                    400,
                    format!(
                        "job {job_id} has no {METADATA_ARTIFACT}, so it did not build packages"
                    ),
                )
            })?;
        if described.size as u64 > MAX_METADATA {
            return Err(reject(
                400,
                "the job's description of its packages is too large",
            ));
        }
        let metadata = ci_json::parse_bytes(&fs::read(artifact_dir.join(METADATA_ARTIFACT))?)
            .map_err(|e| Reject(400, format!("{METADATA_ARTIFACT}: {e}")))?;
        let planned = repo::plan(
            &Build {
                repository: &repository,
                package,
                arch: &job.arch,
                names: &names,
                version: &format!("{version}-{revision}{}", repository.version_suffix),
                own_versions: own_versions.as_deref(),
                artifacts: &job.artifacts,
            },
            &metadata,
        )
        .map_err(|message| Reject(400, format!("job {job_id}: {message}")))?;

        // A rebuild of the same version must carry a higher counter than
        // what is published, so that clients take it as an upgrade.
        let published = self.db.repository_build(name, package, &job.arch)?;
        if let Some(published) = &published {
            let same_build = same_job(published);
            if published.version == version && published.revision >= revision && !same_build {
                return Err(Reject(
                    409,
                    format!(
                        "revision {} of {package} {version} is published for {}, and {revision} is not newer",
                        published.revision, job.arch
                    ),
                ));
            }
        }

        // Files first, then the database, and the index after that: a
        // file that nothing lists yet is harmless, and an index never
        // lists a file that is not there.
        let root = repository.files_root(&self.repositories_dir());
        for file in &planned {
            place(&artifact_dir.join(&file.artifact), &root.join(&file.path))?;
        }
        self.db.publish_build(
            name,
            package,
            &job.arch,
            version,
            revision,
            job_id,
            job.attempt,
            built_against.as_deref(),
            &planned,
        )?;
        did(
            admin,
            format_args!(
            "{name}: published {package} {version} revision {revision} for {} from job {job_id}",
            job.arch
        ),
        );
        Ok(json_ok(Value::object([
            ("package", Value::from(package)),
            ("arch", Value::from(job.arch)),
            (
                "files",
                Value::strings(planned.iter().map(|file| file.path.as_str())),
            ),
        ])))
    }

    /// Works out a promotion of main for the repositories and
    /// architectures given: to what testing lists now, or with `record`,
    /// back to what main listed after that promotion. Returns the change
    /// for each, the same as text, and a mark of everything it was
    /// worked out from. A record may name a repository or architecture
    /// that is no target any more; those are set back too, and are
    /// added to the places returned. The caller holds the lock on
    /// publishing.
    fn main_promotion(
        &self,
        rosdistro: &str,
        places: &[Place],
        record: Option<i64>,
    ) -> Result<(Vec<Place>, Vec<Difference>, String), Reject> {
        let mut places = places.to_vec();
        let mut wanted: BTreeMap<String, BuildList> = BTreeMap::new();
        if let Some(id) = record {
            let promotion = self
                .db
                .promotion(id)?
                .filter(|promotion| promotion.stage == Stage::Main.as_str())
                .ok_or_else(|| reject(404, "no such record of main"))?;
            // A record is of one distribution's main, and not another's.
            if promotion.rosdistro != rosdistro {
                return Err(Reject(
                    409,
                    format!(
                        "record {id} is of the main of {}, not of {rosdistro}",
                        promotion.rosdistro
                    ),
                ));
            }
            if promotion.missing > 0 {
                return Err(Reject(
                    409,
                    format!(
                        "{} of the {} builds of record {id} are no longer stored, so main cannot be set back to it",
                        promotion.missing, promotion.builds
                    ),
                ));
            }
            for build in self.db.promotion_builds(id)? {
                if !places.iter().any(|(_, repository, arch)| {
                    *repository == build.repository && *arch == build.arch
                }) {
                    places.push((String::new(), build.repository.clone(), build.arch.clone()));
                }
                wanted
                    .entry(build.repository)
                    .or_default()
                    .insert((build.arch, build.package), (build.version, build.revision));
            }
        }
        // A repository may hold other distributions' packages and the
        // tools beside this one's. Only its own are promoted, set back
        // or taken away.
        let own = |list: BuildList| of_owner(list, rosdistro);
        let mut differences = Vec::new();
        let mut mark = format!("record {record:?}\n");
        let mut lists: BTreeMap<&str, (BuildList, BuildList)> = BTreeMap::new();
        for (_, repository, arch) in &places {
            if !lists.contains_key(repository.as_str()) {
                let to = own(match record {
                    Some(_) => wanted.remove(repository).unwrap_or_default(),
                    None => build_list(&self.db.stage_builds(repository, Stage::Testing)?),
                });
                let from = own(build_list(&self.db.stage_builds(repository, Stage::Main)?));
                lists.insert(repository, (from, to));
            }
            let (from, to) = &lists[repository.as_str()];
            differences.push(difference(repository, arch, from, to));
        }
        for (repository, (from, to)) in &lists {
            mark.push_str(&format!("{repository}\n{from:?}\n{to:?}\n"));
        }
        let mark = hex_encode(&sha256(mark.as_bytes()));
        drop(lists);
        Ok((places, differences, mark))
    }

    /// Promotes main: makes it list what testing lists, on every target
    /// together, or sets it back to an earlier record. Called without a
    /// mark, it changes nothing and says what it would do, with a mark;
    /// called again with that mark, it does it, unless anything it
    /// would start from has changed since.
    pub(super) fn promote_main(
        &self,
        admin: &str,
        rosdistro: &str,
        places: &[Place],
        body: &Value,
    ) -> Result<Response, Reject> {
        self.signing_key()?;
        let record = body.get("to").filter(|to| !to.is_null());
        let record = match record {
            Some(to) => Some(
                to.as_i64()
                    .ok_or_else(|| reject(400, "\"to\" must be the number of a record"))?,
            ),
            None => None,
        };
        let confirmed = body.get("mark").and_then(Value::as_str);
        let _guard = self.publishing.lock().unwrap_or_else(|e| e.into_inner());
        let (places, differences, mark) = self.main_promotion(rosdistro, places, record)?;
        let mut targets = Vec::new();
        let mut totals = [0usize; 3];
        for ((target, repository, arch), (_, lines)) in places.iter().zip(&differences) {
            for (total, lines) in totals.iter_mut().zip(lines) {
                *total += lines.len();
            }
            targets.push(Value::object([
                ("target", Value::from(target.as_str())),
                ("repository", Value::from(repository.as_str())),
                ("arch", Value::from(arch.as_str())),
                ("added", Value::strings(&lines[0])),
                ("updated", Value::strings(&lines[1])),
                ("removed", Value::strings(&lines[2])),
            ]));
        }
        let changes = totals.iter().sum::<usize>();
        let mut reply = vec![
            ("rosdistro", Value::from(rosdistro)),
            ("mark", Value::from(mark.as_str())),
            ("changes", Value::Int(changes as i64)),
            ("targets", Value::Array(targets)),
        ];
        let Some(confirmed) = confirmed else {
            reply.push(("promoted", Value::Bool(false)));
            return Ok(json_ok(Value::object(reply)));
        };
        if confirmed != mark {
            return Err(reject(
                409,
                "testing or main changed since the promotion was shown; look at it again",
            ));
        }
        if changes == 0 {
            return Err(reject(409, "main already lists exactly that"));
        }
        let summary = format!(
            "{} added, {} updated, {} removed on {} targets",
            totals[0],
            totals[1],
            totals[2],
            places.len()
        );
        let repositories: Vec<String> = places
            .iter()
            .map(|(_, repository, _)| repository.clone())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let changes: Vec<StageChange> = differences.into_iter().map(|(change, _)| change).collect();
        let id = self.db.apply_promotion(
            Stage::Main,
            rosdistro,
            if record.is_some() {
                "set_back"
            } else {
                "promote"
            },
            admin,
            record,
            &summary,
            &changes,
            Some(&repositories),
        )?;
        did(
            admin,
            format_args!(
                "{} main of {rosdistro}{}: {summary}; record {id}",
                if record.is_some() {
                    "set back"
                } else {
                    "promoted"
                },
                record.map_or(String::new(), |to| format!(" to record {to}")),
            ),
        );
        for repository in &repositories {
            self.write_repository(&self.load_repository(repository)?)?;
        }
        reply.push(("promoted", Value::Bool(true)));
        reply.push(("record", Value::Int(id)));
        Ok(json_ok(Value::object(reply)))
    }

    /// The records of the promotions of a stage, the newest first.
    pub(super) fn list_promotions(&self, stage: &str) -> Result<Response, Reject> {
        let stage = Stage::parse(stage)
            .filter(|stage| *stage != Stage::Building)
            .ok_or_else(|| reject(404, "no such stage"))?;
        let promotions = self.db.promotions(stage, 200)?;
        Ok(json_ok(Value::object([(
            "promotions",
            Value::Array(
                promotions
                    .into_iter()
                    .map(|p| {
                        Value::object([
                            ("record", Value::Int(p.id)),
                            ("rosdistro", Value::from(p.rosdistro)),
                            ("stage", Value::from(p.stage)),
                            ("kind", Value::from(p.kind)),
                            ("admin", Value::from(p.admin)),
                            ("set_back_to", p.set_back_to.map_or(Value::Null, Value::Int)),
                            ("summary", Value::from(p.summary)),
                            ("at", Value::from(p.created_at)),
                            ("builds", Value::Int(p.builds)),
                            ("builds_no_longer_stored", Value::Int(p.missing)),
                        ])
                    })
                    .collect(),
            ),
        )])))
    }

    /// The list of builds one promotion recorded.
    pub(super) fn promotion_record(&self, id: &str) -> Result<Response, Reject> {
        let id = id
            .parse::<i64>()
            .map_err(|_| reject(404, "no such record"))?;
        let promotion = self
            .db
            .promotion(id)?
            .ok_or_else(|| reject(404, "no such record"))?;
        let builds = self.db.promotion_builds(id)?;
        Ok(json_ok(Value::object([
            ("record", Value::Int(promotion.id)),
            ("rosdistro", Value::from(promotion.rosdistro)),
            ("stage", Value::from(promotion.stage)),
            ("kind", Value::from(promotion.kind)),
            ("admin", Value::from(promotion.admin)),
            (
                "set_back_to",
                promotion.set_back_to.map_or(Value::Null, Value::Int),
            ),
            ("summary", Value::from(promotion.summary)),
            ("at", Value::from(promotion.created_at)),
            (
                "builds",
                Value::Array(
                    builds
                        .into_iter()
                        .map(|b| {
                            Value::object([
                                ("repository", Value::from(b.repository)),
                                ("package", Value::from(b.package)),
                                ("arch", Value::from(b.arch)),
                                ("version", Value::from(b.version)),
                                ("revision", Value::Int(b.revision)),
                                ("stored", Value::Bool(b.stored)),
                            ])
                        })
                        .collect(),
                ),
            ),
        ])))
    }

    /// Serves the repositories, read-only, to anyone. Everything under
    /// the repository directory is public by nature.
    pub fn handle_repository(&self, request: &mut Request<'_>) -> Response {
        if request.method != "GET" {
            return Response::text(405, "only GET is supported\n");
        }
        let segments = path_segments(&request.path);
        // Nothing hidden, nothing above the root, and no name that means
        // something else to a filesystem.
        let plain = !segments.is_empty()
            && segments.iter().all(|segment| {
                !segment.starts_with('.')
                    && !segment.contains(['\\', '\0', ':'])
                    && segment.len() <= 255
            });
        if plain {
            let path = segments
                .iter()
                .fold(self.settings.data_dir.join("repos"), |path, segment| {
                    path.join(segment)
                });
            if let Ok(file) = File::open(&path) {
                if let Ok(metadata) = file.metadata() {
                    if metadata.is_file() {
                        return Response::file("application/octet-stream", file, metadata.len());
                    }
                }
            }
        }
        Response::text(404, "not found\n")
    }
}

fn builds_json(builds: Vec<PublishedBuild>) -> Value {
    Value::Array(
        builds
            .into_iter()
            .map(|b| {
                Value::object([
                    ("package", Value::from(b.package)),
                    ("arch", Value::from(b.arch)),
                    ("version", Value::from(b.version)),
                    ("revision", Value::Int(b.revision)),
                    ("job_id", Value::Int(b.job_id)),
                    ("attempt", Value::Int(b.attempt)),
                    ("published_at", Value::from(b.published_at)),
                    (
                        "built_against",
                        b.built_against.map_or(Value::Null, Value::from),
                    ),
                ])
            })
            .collect(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn what_a_build_was_built_against_is_checked() {
        let text = |json: &str| built_against_text(&ci_json::parse(json).unwrap());
        assert_eq!(
            text(r#"{"b": "1.0.0-2", "a": "0.3.1-10"}"#).ok().unwrap(),
            "a=0.3.1-10 b=1.0.0-2"
        );
        assert_eq!(text("{}").ok().unwrap(), "");
        for bad in [
            r#"{"a": "1.0.0"}"#,
            r#"{"a": "1.0.0-x"}"#,
            r#"{"a b": "1.0.0-1"}"#,
            r#"{"a": "1.0.0 b=2-1"}"#,
            r#"{"a": 1}"#,
            "[]",
        ] {
            assert!(text(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn the_difference_between_two_lists() {
        let list = |builds: &[(&str, &str, &str, i64)]| -> BuildList {
            builds
                .iter()
                .map(|(arch, package, version, revision)| {
                    (
                        (arch.to_string(), package.to_string()),
                        (version.to_string(), *revision),
                    )
                })
                .collect()
        };
        let from = list(&[
            ("amd64", "same", "1.0.0", 1),
            ("amd64", "rebuilt", "1.0.0", 1),
            ("amd64", "gone", "1.0.0", 1),
            ("arm64", "other", "1.0.0", 1),
        ]);
        let to = list(&[
            ("amd64", "same", "1.0.0", 1),
            ("amd64", "rebuilt", "1.0.0", 2),
            ("amd64", "new", "2.0.0", 1),
        ]);
        let (change, [added, updated, removed]) = difference("r", "amd64", &from, &to);
        assert_eq!(added, ["new 2.0.0-1"]);
        assert_eq!(updated, ["rebuilt 1.0.0-1 -> 1.0.0-2"]);
        assert_eq!(removed, ["gone 1.0.0-1"]);
        assert_eq!(change.remove, ["gone"]);
        assert_eq!(
            change.set,
            [
                ("new".to_string(), "2.0.0".to_string(), 1),
                ("rebuilt".to_string(), "1.0.0".to_string(), 2)
            ]
        );
        // The other architecture is not touched by this one's change.
        let (change, _) = difference("r", "arm64", &from, &to);
        assert_eq!(
            (change.remove, change.set.len()),
            (vec!["other".to_string()], 0)
        );
    }

    #[test]
    fn names_and_versions() {
        assert!(is_package_name("ament_cmake_core"));
        assert!(is_tool_name("colcon-core") && is_tool_name("catkin_pkg"));
        // A build may say it was built against a tool.
        let against = ci_json::parse(r#"{"colcon-core": "0.21.3-2", "low": "1.0.0-1"}"#).unwrap();
        assert_eq!(
            built_against_text(&against).ok().as_deref(),
            Some("colcon-core=0.21.3-2 low=1.0.0-1")
        );
        assert!(!is_tool_name("-x") && !is_tool_name("a/b") && !is_tool_name("Colcon"));
        assert!(
            !is_package_name("ament-cmake") && !is_package_name("../x") && !is_package_name("")
        );
        assert!(
            is_version_text("0.19.1") && is_version_text(".el10") && is_version_text("resolute")
        );
        assert!(!is_version_text("1-2") && !is_version_text("1 2") && !is_version_text("1/2"));
        assert!(is_binary_name("ros-rolling-ament-package-runtime"));
        assert!(!is_binary_name("a b") && !is_binary_name("a/b"));
    }

    #[test]
    fn placed_files_replace_what_was_there() {
        let dir = std::env::temp_dir().join(format!("ros2ci-place-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("a"), "one").unwrap();
        fs::write(dir.join("b"), "two").unwrap();
        let target = dir.join("pool/x/file.deb");
        place(&dir.join("a"), &target).unwrap();
        assert_eq!(fs::read_to_string(&target).unwrap(), "one");
        place(&dir.join("b"), &target).unwrap();
        assert_eq!(fs::read_to_string(&target).unwrap(), "two");
        assert_eq!(fs::read_to_string(dir.join("a")).unwrap(), "one");
        // The same file a second time leaves nothing behind.
        place(&dir.join("b"), &target).unwrap();
        let names: Vec<_> = fs::read_dir(dir.join("pool/x"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(names, ["file.deb"]);
        fs::remove_dir_all(&dir).unwrap();
    }
}
