// Copyright 2026 The ros2ci authors
// SPDX-License-Identifier: Apache-2.0

//! The source archive: every release, kept as the tarball a job made of
//! it, named by the tarball's hash.
//!
//! A release is archived once. The entry for a version of a repository
//! is never replaced: if upstream later moves the tag, the archive still
//! holds what was released, and builds go on reading that. Package
//! builds name the tarball by its hash as an `archive:` input.

use std::fs::{self, File};
use std::path::PathBuf;

use ci_http::server::{Request, Response};
use ci_json::Value;
use ci_protocol::{JobDescription, Outcome};

use super::repositories::place;
use super::{did, int_field, is_label, json_ok, read_json, reject, str_field, Coordinator, Reject};
use crate::db::{ArchivedRelease, Worker};

/// What a source archive job calls the tarball and its description.
const TARBALL_ARTIFACT: &str = "source.tar.gz";
const RECORD_ARTIFACT: &str = "record.json";

/// Largest description read.
const MAX_RECORD: u64 = 16 * 1024 * 1024;

/// A ROS package or repository name.
fn is_ros_name(text: &str) -> bool {
    !text.is_empty()
        && text.len() <= 128
        && text
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
}

fn is_version(text: &str) -> bool {
    !text.is_empty()
        && text.len() <= 64
        && text.starts_with(|c: char| c.is_ascii_digit())
        && text
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || ".+~".contains(c))
}

/// A git commit id: 40 or 64 lower-case hex digits.
fn is_commit(text: &str) -> bool {
    matches!(text.len(), 40 | 64)
        && text
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn is_sha256(text: &str) -> bool {
    text.len() == 64 && is_commit(text)
}

/// Text that goes into records and logs: one line, no control characters.
fn is_plain_text(text: &str) -> bool {
    !text.is_empty() && text.len() <= 512 && !text.chars().any(char::is_control)
}

/// Where the tarballs of the tool packages are kept in the archive, in
/// place of a ROS distribution: they belong to none. No distribution
/// can have this name.
pub(super) const TOOLS_ARCHIVE: &str = "tools";

/// What a tool's entry may say in place of its `stdeb.cfg`: the part of
/// its packages' versions after the dash, and what follows the
/// project's own version before it.
pub(super) const TOOL_OVERRIDES: [&str; 2] = ["debian_version", "upstream_version_suffix"];

/// The part of a Debian version after the dash, or a part put before or
/// after a project's own version.
fn is_version_part(text: &str) -> bool {
    !text.is_empty()
        && text.len() <= 32
        && text
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || ".+~".contains(c))
}

/// The text of a spec file, for a tool that is built as an RPM: lines
/// of text, of a size that a job can be told as a parameter.
fn is_spec_text(text: &str) -> bool {
    !text.trim().is_empty()
        && text.len() <= 32 * 1024
        && !text
            .chars()
            .any(|c| c.is_control() && c != '\n' && c != '\t')
}

/// Whether this is the name of a Debian package.
fn is_debian_name(text: &str) -> bool {
    (2..=128).contains(&text.len())
        && text.starts_with(|c: char| c.is_ascii_lowercase() || c.is_ascii_digit())
        && text
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || "+.-".contains(c))
}

/// The packages a tool's source makes, as the release check or the tool
/// archive job described them: each with its name, its whole version,
/// the section of `stdeb.cfg` it is from and the packages it needs. A
/// package of a tool with a spec may say `dist`: that its version is
/// followed by the suffix of the repository it is published in.
/// Written again with only what is understood. `None` if one is not
/// described properly, or if there is none.
pub(super) fn tool_packages(tool: &Value) -> Option<Vec<Value>> {
    let mut packages = Vec::new();
    for package in tool.get("packages")?.as_array()? {
        let field = |name: &str| package.get(name).and_then(Value::as_str).unwrap_or("");
        let (name, version, section) = (field("name"), field("version"), field("section"));
        let (upstream, debian) = version.rsplit_once('-')?;
        let depends: Vec<&str> = package
            .get("depends")
            .and_then(Value::as_array)
            .unwrap_or_default()
            .iter()
            .map(|name| name.as_str().filter(|name| is_debian_name(name)))
            .collect::<Option<_>>()?;
        if !is_debian_name(name)
            || !is_version(upstream)
            || !is_version_part(debian)
            || !is_plain_text(section)
        {
            return None;
        }
        let mut described = vec![
            ("name", Value::from(name)),
            ("version", Value::from(version)),
            ("section", Value::from(section)),
            ("depends", Value::strings(depends)),
        ];
        if package.get("dist").and_then(Value::as_bool) == Some(true) {
            described.push(("dist", Value::Bool(true)));
        }
        packages.push(Value::object(described));
    }
    (!packages.is_empty()).then_some(packages)
}

/// The package files of a binary, as the release check described them:
/// each with the name, version and architecture its file name states,
/// the address it is fetched from and the SHA-256 it must have. Written
/// again with only what is understood. `None` if one is not described
/// properly, or if there is none.
pub(super) fn binary_packages(binary: &Value) -> Option<Vec<Value>> {
    let mut packages = Vec::new();
    for package in binary.get("packages")?.as_array()? {
        let field = |name: &str| package.get(name).and_then(Value::as_str).unwrap_or("");
        let (name, version, architecture) =
            (field("name"), field("version"), field("architecture"));
        let (url, sha256) = (field("url"), field("sha256"));
        let version_ok = version.starts_with(|c: char| c.is_ascii_digit())
            && version.len() <= 64
            && version
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || ".+~-".contains(c));
        if !is_debian_name(name)
            || !version_ok
            || architecture.is_empty()
            || architecture.len() > 16
            || !architecture
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
            || !(url.starts_with("http://") || url.starts_with("https://"))
            || !is_plain_text(url)
            || url.contains(' ')
            || !is_sha256(sha256)
        {
            return None;
        }
        packages.push(Value::object([
            ("name", Value::from(name)),
            ("version", Value::from(version)),
            ("architecture", Value::from(architecture)),
            ("url", Value::from(url)),
            ("sha256", Value::from(sha256)),
        ]));
    }
    (!packages.is_empty()).then_some(packages)
}

/// The package formats a build setting can be for, and the settings.
pub(super) const BUILD_FORMATS: [&str; 2] = ["deb", "rpm"];
const BUILD_SETTINGS: [&str; 3] = ["cmake_args", "compiler_flags", "undefine_macros"];
/// The setting that is not a list of words: groups, each with a member.
const BUILD_ONE_OF: &str = "run_with_one_of";
/// The setting that is true or false, and that only RPM has: whether a
/// run path that is absolute passes the check after the install.
const BUILD_ABSOLUTE_RPATH: &str = "allow_absolute_rpath";

/// Whether this is the name of an RPM macro.
fn is_macro_name(text: &str) -> bool {
    (3..=64).contains(&text.len())
        && !text.starts_with(|c: char| c.is_ascii_digit())
        && text.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// Whether this is one argument for CMake or one flag for a compiler: a
/// word that starts with a dash, with nothing in it that a makefile, a
/// spec file or a shell reads as more than part of a word.
fn is_build_option(text: &str) -> bool {
    let mut chars = text.chars();
    chars.next() == Some('-')
        && text.len() <= 256
        && chars
            .next()
            .is_some_and(|c| c.is_ascii_alphanumeric() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || "_.:=+/,@-".contains(c))
}

/// How a package's build differs from the build every package gets, as
/// the release check or the source archive job described it: by package
/// format, the arguments for CMake, the flags for the compilers, for RPM
/// packages the macros to undefine and whether an absolute run path is
/// allowed, and the groups of which one member is
/// enough where the package runs.
/// Written again in one order, so that the same settings are the same
/// text. `None` for a package that has none; an error for settings that
/// are not understood, since leaving one out would be another build.
pub(super) fn build_settings(package: &Value) -> Result<Option<Value>, ()> {
    let Some(build) = package.get("build") else {
        return Ok(None);
    };
    let by_format = build.as_object().ok_or(())?;
    if by_format
        .iter()
        .any(|(format, _)| !BUILD_FORMATS.contains(&format.as_str()))
    {
        return Err(());
    }
    let mut formats = Vec::new();
    for format in BUILD_FORMATS {
        let Some(said) = build.get(format) else {
            continue;
        };
        let said = said.as_object().ok_or(())?;
        if said.iter().any(|(setting, _)| {
            !BUILD_SETTINGS.contains(&setting.as_str())
                && setting != BUILD_ONE_OF
                && setting != BUILD_ABSOLUTE_RPATH
        }) {
            return Err(());
        }
        let mut settings = Vec::new();
        if let Some((_, allowed)) = said.iter().find(|(name, _)| name == BUILD_ABSOLUTE_RPATH) {
            let allowed = allowed.as_bool().ok_or(())?;
            if allowed && format != "rpm" {
                return Err(());
            }
            if allowed {
                settings.push((BUILD_ABSOLUTE_RPATH.to_string(), Value::Bool(true)));
            }
        }
        for setting in BUILD_SETTINGS {
            let Some((_, options)) = said.iter().find(|(name, _)| name == setting) else {
                continue;
            };
            // Macros are undefined in a spec file, which only RPM has.
            let macros = setting == "undefine_macros";
            if macros && format != "rpm" {
                return Err(());
            }
            let options: Vec<&str> = options
                .as_array()
                .ok_or(())?
                .iter()
                .map(|option| {
                    option
                        .as_str()
                        .filter(|text| {
                            if macros {
                                is_macro_name(text)
                            } else {
                                is_build_option(text)
                            }
                        })
                        .ok_or(())
                })
                .collect::<Result<_, _>>()?;
            if !options.is_empty() {
                settings.push((setting.to_string(), Value::strings(options)));
            }
        }
        // The groups of which one member is enough where the package
        // runs, each with the member that is preferred: names, in order.
        if let Some((_, groups)) = said.iter().find(|(name, _)| name == BUILD_ONE_OF) {
            let mut groups: Vec<(String, Value)> = groups
                .as_object()
                .ok_or(())?
                .iter()
                .map(|(group, member)| {
                    let member = member.as_str().filter(|name| is_ros_name(name)).ok_or(())?;
                    if !is_ros_name(group) {
                        return Err(());
                    }
                    Ok((group.clone(), Value::from(member)))
                })
                .collect::<Result<_, ()>>()?;
            groups.sort_by(|a, b| a.0.cmp(&b.0));
            if groups.windows(2).any(|pair| pair[0].0 == pair[1].0) {
                return Err(());
            }
            if !groups.is_empty() {
                settings.push((BUILD_ONE_OF.to_string(), Value::Object(groups)));
            }
        }
        if !settings.is_empty() {
            formats.push((format.to_string(), Value::Object(settings)));
        }
    }
    Ok((!formats.is_empty()).then_some(Value::Object(formats)))
}

fn release_json(release: &ArchivedRelease) -> Value {
    // The record was written by this coordinator as JSON.
    ci_json::parse(&release.record).unwrap_or(Value::Null)
}

impl Coordinator {
    fn archive_path(&self, sha256: &str) -> PathBuf {
        self.settings
            .data_dir
            .join("archive")
            .join(format!("{sha256}.tar.gz"))
    }

    /// Takes the tarball a source archive job made into the archive.
    ///
    /// The caller states which release it is and which commit it must
    /// be. The job's own description has to agree, and the tarball is
    /// named by the hash this coordinator computed when it was uploaded.
    pub(super) fn archive_release(
        &self,
        admin: &str,
        request: &mut Request<'_>,
    ) -> Result<Response, Reject> {
        let body = read_json(request)?;
        self.archive_job(admin, &body)
    }

    /// Archives a release from the body of an archive call. The
    /// reconciler calls this too.
    pub(super) fn archive_job(&self, admin: &str, body: &Value) -> Result<Response, Reject> {
        let job_id = int_field(body, "job_id")?;
        let rosdistro = str_field(body, "rosdistro")?;
        let repository = str_field(body, "repository")?;
        let version = str_field(body, "version")?;
        let url = str_field(body, "url")?;
        let tag = str_field(body, "tag")?;
        let commit = str_field(body, "commit")?;
        if !is_label(rosdistro)
            || !is_ros_name(repository)
            || !is_version(version)
            || !is_plain_text(url)
            || !is_plain_text(tag)
            || !is_commit(commit)
        {
            return Err(reject(400, "the release is not described properly"));
        }

        let job = self
            .db
            .job_status(job_id)?
            .ok_or_else(|| reject(404, "no such job"))?;
        if job.state != "finished" || job.outcome.as_deref() != Some(Outcome::Success.as_str()) {
            return Err(Reject(
                409,
                format!("job {job_id} has not succeeded, so there is nothing to archive"),
            ));
        }
        let artifact = |path: &str| {
            job.artifacts
                .iter()
                .find(|a| a.path == path)
                .ok_or_else(|| Reject(400, format!("job {job_id} has no {path}")))
        };
        let tarball = artifact(TARBALL_ARTIFACT)?;
        if artifact(RECORD_ARTIFACT)?.size as u64 > MAX_RECORD {
            return Err(reject(
                400,
                "the job's description of the release is too large",
            ));
        }
        let artifact_dir = self.artifact_dir(job_id, job.attempt);
        let described = ci_json::parse_bytes(&fs::read(artifact_dir.join(RECORD_ARTIFACT))?)
            .map_err(|e| Reject(400, format!("{RECORD_ARTIFACT}: {e}")))?;
        let stated = |name: &str| described.get(name).and_then(Value::as_str).unwrap_or("");
        for (name, expected) in [
            ("repository", repository),
            ("version", version),
            ("url", url),
            ("tag", tag),
            ("commit", commit),
        ] {
            if stated(name) != expected {
                return Err(Reject(
                    400,
                    format!(
                        "job {job_id} archived {name} {:?}, not {expected:?}",
                        stated(name)
                    ),
                ));
            }
        }
        if !stated("sha256").eq_ignore_ascii_case(&tarball.sha256) {
            return Err(Reject(
                400,
                format!("job {job_id} describes a tarball other than the one it uploaded"),
            ));
        }

        // The packages in the release, as the job found them at the tag.
        // Every one must carry the release's version.
        let mut packages = Vec::new();
        for package in described
            .get("packages")
            .and_then(Value::as_array)
            .unwrap_or_default()
        {
            let field = |name: &str| package.get(name).and_then(Value::as_str).unwrap_or("");
            let (name, path, build_type) = (field("name"), field("path"), field("build_type"));
            if !is_ros_name(name) || !is_plain_text(path) || !is_plain_text(build_type) {
                return Err(reject(
                    400,
                    "a package of the release is not described properly",
                ));
            }
            if field("version") != version {
                return Err(Reject(
                    400,
                    format!(
                        "package {name} has version {:?}, and the release is {version}",
                        field("version")
                    ),
                ));
            }
            // The rosdep keys the package names, which is what orders
            // builds once they are matched against the released packages.
            let words = |name: &str| -> Vec<&str> {
                package
                    .get(name)
                    .and_then(Value::as_array)
                    .unwrap_or_default()
                    .iter()
                    .filter_map(Value::as_str)
                    .collect()
            };
            // What it needs to build and run, what only its tests need,
            // the groups it is a member of, and the groups it depends on.
            let (depends, test_depends, groups, group_depends) = (
                words("depends"),
                words("test_depends"),
                words("groups"),
                words("group_depends"),
            );
            if !depends
                .iter()
                .chain(&test_depends)
                .chain(&groups)
                .chain(&group_depends)
                .all(|key| is_plain_text(key))
            {
                return Err(reject(
                    400,
                    "a package of the release is not described properly",
                ));
            }
            let build = build_settings(package).map_err(|()| {
                Reject(
                    400,
                    format!("the build settings of package {name} are not understood"),
                )
            })?;
            let mut members = vec![
                ("name", Value::from(name)),
                ("path", Value::from(path)),
                ("build_type", Value::from(build_type)),
                ("depends", Value::strings(depends)),
                ("test_depends", Value::strings(test_depends)),
                ("groups", Value::strings(groups)),
                ("group_depends", Value::strings(group_depends)),
            ];
            if let Some(build) = build {
                members.push(("build", build));
            }
            packages.push(Value::object(members));
        }
        if packages.is_empty() {
            return Err(reject(400, "the release holds no packages"));
        }
        let skipped: Vec<&str> = described
            .get("skipped")
            .and_then(Value::as_array)
            .unwrap_or_default()
            .iter()
            .filter_map(Value::as_str)
            .filter(|name| is_ros_name(name))
            .collect();

        let _guard = self.publishing.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(existing) = self.db.archived_release(rosdistro, repository, version)? {
            // Archiving the same commit again gives the same tarball and
            // changes nothing. Anything else is refused: what was
            // released stays what was released.
            if existing.commit == commit && existing.sha256 == tarball.sha256 {
                // The same tarball again. What may differ is which of
                // its packages are released, or how much is recorded
                // about them; the record is brought up to date.
                let mut updated = release_json(&existing);
                if let Value::Object(members) = &mut updated {
                    members.retain(|(name, _)| name != "packages" && name != "skipped");
                    members.push(("packages".to_string(), Value::Array(packages)));
                    members.push(("skipped".to_string(), Value::strings(skipped)));
                }
                let record = updated.to_json();
                if record != existing.record {
                    self.db
                        .complete_archive_record(rosdistro, repository, version, &record)?;
                    did(
                        admin,
                        format_args!("updated the record of {repository} {version}"),
                    );
                }
                return Ok(Response::json(200, record));
            }
            return Err(Reject(
                409,
                format!(
                    "{repository} {version} is already archived, from commit {} as {}",
                    existing.commit, existing.sha256
                ),
            ));
        }
        place(
            &artifact_dir.join(TARBALL_ARTIFACT),
            &self.archive_path(&tarball.sha256),
        )?;
        let release = ArchivedRelease {
            rosdistro: rosdistro.to_string(),
            repository: repository.to_string(),
            version: version.to_string(),
            commit: commit.to_string(),
            sha256: tarball.sha256.clone(),
            record: Value::object([
                ("rosdistro", Value::from(rosdistro)),
                ("repository", Value::from(repository)),
                ("version", Value::from(version)),
                ("url", Value::from(url)),
                ("tag", Value::from(tag)),
                ("commit", Value::from(commit)),
                ("sha256", Value::from(tarball.sha256.as_str())),
                ("size", Value::Int(tarball.size)),
                ("packages", Value::Array(packages)),
                ("skipped", Value::strings(skipped)),
                (
                    "rosdistro_url",
                    Value::from(
                        Some(stated("rosdistro_url"))
                            .filter(|text| is_plain_text(text))
                            .unwrap_or(""),
                    ),
                ),
                ("job_id", Value::Int(job_id)),
            ])
            .to_json(),
        };
        self.db.archive_release(&release, job_id, job.attempt)?;
        did(
            admin,
            format_args!(
                "archived {repository} {version} of {rosdistro} from commit {commit} as {}",
                tarball.sha256
            ),
        );
        Ok(Response::json(201, release.record))
    }

    /// Takes the tarball a tool archive job made into the archive. The
    /// reconciler calls this.
    ///
    /// A tool belongs to no ROS distribution; its tarball is kept under
    /// [`TOOLS_ARCHIVE`] where a release's is kept under its
    /// distribution. The caller states which tool it is and which
    /// commit it must be, and the job's own description has to agree.
    pub(super) fn archive_tool(&self, admin: &str, body: &Value) -> Result<Response, Reject> {
        let job_id = int_field(body, "job_id")?;
        let name = str_field(body, "name")?;
        let version = str_field(body, "version")?;
        let url = str_field(body, "url")?;
        let tag = str_field(body, "tag")?;
        let commit = str_field(body, "commit")?;
        let said = |name: &str| body.get(name).and_then(Value::as_str);
        let overrides = TOOL_OVERRIDES.map(|name| (name, said(name)));
        // For a tool that is built as an RPM: its spec.
        let spec = said("spec");
        if !is_ros_name(name)
            || !is_version(version)
            || !is_plain_text(url)
            || !is_plain_text(tag)
            || !is_commit(commit)
            || overrides
                .iter()
                .any(|(_, value)| value.is_some_and(|text| !is_version_part(text)))
            || spec.is_some_and(|text| !is_spec_text(text))
        {
            return Err(reject(400, "the tool is not described properly"));
        }
        let job = self
            .db
            .job_status(job_id)?
            .ok_or_else(|| reject(404, "no such job"))?;
        if job.state != "finished" || job.outcome.as_deref() != Some(Outcome::Success.as_str()) {
            return Err(Reject(
                409,
                format!("job {job_id} has not succeeded, so there is nothing to archive"),
            ));
        }
        let artifact = |path: &str| {
            job.artifacts
                .iter()
                .find(|a| a.path == path)
                .ok_or_else(|| Reject(400, format!("job {job_id} has no {path}")))
        };
        let tarball = artifact(TARBALL_ARTIFACT)?;
        if artifact(RECORD_ARTIFACT)?.size as u64 > MAX_RECORD {
            return Err(reject(
                400,
                "the job's description of the tool is too large",
            ));
        }
        let artifact_dir = self.artifact_dir(job_id, job.attempt);
        let described = ci_json::parse_bytes(&fs::read(artifact_dir.join(RECORD_ARTIFACT))?)
            .map_err(|e| Reject(400, format!("{RECORD_ARTIFACT}: {e}")))?;
        let stated = |name: &str| described.get(name).and_then(Value::as_str).unwrap_or("");
        for (what, expected) in [
            ("kind", "tool"),
            ("name", name),
            ("version", version),
            ("url", url),
            ("tag", tag),
            ("commit", commit),
        ] {
            if stated(what) != expected {
                return Err(Reject(
                    400,
                    format!(
                        "job {job_id} archived {what} {:?}, not {expected:?}",
                        stated(what)
                    ),
                ));
            }
        }
        if overrides
            .iter()
            .any(|(name, value)| described.get(name).and_then(Value::as_str) != *value)
        {
            return Err(Reject(
                400,
                format!("job {job_id} archived the tool with other versions for its packages"),
            ));
        }
        if described.get("spec").and_then(Value::as_str) != spec {
            return Err(Reject(
                400,
                format!("job {job_id} archived the tool with another spec"),
            ));
        }
        if !stated("sha256").eq_ignore_ascii_case(&tarball.sha256) {
            return Err(Reject(
                400,
                format!("job {job_id} describes a tarball other than the one it uploaded"),
            ));
        }
        let packages = tool_packages(&described)
            .ok_or_else(|| reject(400, "a package of the tool is not described properly"))?;
        // Only a package of a spec follows the repository's suffix.
        if spec.is_none() && packages.iter().any(|package| package.get("dist").is_some()) {
            return Err(reject(
                400,
                "a package of the tool is not described properly",
            ));
        }

        let mut record = vec![
            ("kind", Value::from("tool")),
            ("name", Value::from(name)),
            ("version", Value::from(version)),
            ("url", Value::from(url)),
            ("tag", Value::from(tag)),
            ("commit", Value::from(commit)),
            (
                overrides[0].0,
                overrides[0].1.map_or(Value::Null, Value::from),
            ),
            (
                overrides[1].0,
                overrides[1].1.map_or(Value::Null, Value::from),
            ),
            ("sha256", Value::from(tarball.sha256.as_str())),
            ("size", Value::Int(tarball.size)),
            ("packages", Value::Array(packages)),
            ("job_id", Value::Int(job_id)),
        ];
        if let Some(spec) = spec {
            record.push(("spec", Value::from(spec)));
        }
        let record = Value::object(record).to_json();
        let _guard = self.publishing.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(existing) = self.db.archived_release(TOOLS_ARCHIVE, name, version)? {
            // The same commit gives the same tarball. What may differ is
            // the versions its packages are to carry; the record is
            // brought up to date. Anything else is refused.
            if existing.commit != commit || existing.sha256 != tarball.sha256 {
                return Err(Reject(
                    409,
                    format!(
                        "the tool {name} {version} is already archived, from commit {} as {}",
                        existing.commit, existing.sha256
                    ),
                ));
            }
            if record != existing.record {
                self.db
                    .complete_archive_record(TOOLS_ARCHIVE, name, version, &record)?;
                did(
                    admin,
                    format_args!("updated the record of the tool {name} {version}"),
                );
            }
            return Ok(Response::json(200, record));
        }
        place(
            &artifact_dir.join(TARBALL_ARTIFACT),
            &self.archive_path(&tarball.sha256),
        )?;
        let release = ArchivedRelease {
            rosdistro: TOOLS_ARCHIVE.to_string(),
            repository: name.to_string(),
            version: version.to_string(),
            commit: commit.to_string(),
            sha256: tarball.sha256.clone(),
            record,
        };
        self.db.archive_release(&release, job_id, job.attempt)?;
        did(
            admin,
            format_args!(
                "archived the tool {name} {version} from commit {commit} as {}",
                tarball.sha256
            ),
        );
        Ok(Response::json(201, release.record))
    }

    /// Every archived release of a ROS distribution.
    pub(super) fn archived_releases(&self, rosdistro: &str) -> Result<Response, Reject> {
        if !is_label(rosdistro) {
            return Err(reject(404, "no such distribution"));
        }
        let releases = self.db.archived_releases(rosdistro)?;
        Ok(json_ok(Value::object([(
            "releases",
            Value::Array(releases.iter().map(release_json).collect()),
        )])))
    }

    /// Whether a tarball of this hash is in the archive.
    pub(super) fn is_archived(&self, sha256: &str) -> Result<bool, Reject> {
        Ok(self.db.archived_tarball(sha256)?)
    }

    /// Serves an archived tarball to the worker running a job that
    /// names it as an input.
    pub(super) fn download_archived(
        &self,
        worker: &Worker,
        job_id: i64,
        attempt: i64,
        sha256: &str,
    ) -> Result<Response, Reject> {
        let description = self
            .db
            .held_job_description(job_id, worker.id, attempt)?
            .ok_or_else(|| reject(409, "this job no longer belongs to this worker"))?;
        let job = JobDescription::parse(&description).map_err(|e| {
            eprintln!("error: job {job_id} has an unreadable description: {e}");
            reject(500, "internal error")
        })?;
        if !is_sha256(sha256) || !job.archived_sources().contains(&sha256) {
            return Err(reject(404, "this job does not read that tarball"));
        }
        let file = File::open(self.archive_path(sha256))?;
        let len = file.metadata()?.len();
        Ok(Response::file("application/octet-stream", file, len))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_settings_are_kept_in_one_order_and_nothing_else_is_let_in() {
        let package =
            |build: &str| ci_json::parse(&format!(r#"{{"name":"a","build":{build}}}"#)).unwrap();
        let kept = |build: &str| {
            build_settings(&package(build)).map(|kept| kept.map(|value| value.to_json()))
        };
        assert_eq!(
            build_settings(&ci_json::parse(r#"{"name":"a"}"#).unwrap()),
            Ok(None)
        );
        assert_eq!(
            kept(r#"{"rpm":{"compiler_flags":["-Wp,-U_FORTIFY_SOURCE"],"cmake_args":["-DA=ON"]},"deb":{"cmake_args":["-DA=ON","-DB=/x:y"]}}"#),
            Ok(Some(
                r#"{"deb":{"cmake_args":["-DA=ON","-DB=/x:y"]},"rpm":{"cmake_args":["-DA=ON"],"compiler_flags":["-Wp,-U_FORTIFY_SOURCE"]}}"#
                    .to_string()
            ))
        );
        assert_eq!(
            kept(r#"{"rpm":{"undefine_macros":["_annotated_build"]}}"#),
            Ok(Some(
                r#"{"rpm":{"undefine_macros":["_annotated_build"]}}"#.to_string()
            ))
        );
        assert_eq!(
            kept(r#"{"deb":{"run_with_one_of":{"zz":"b","rmw_implementation_packages":"rmw_fastrtps_cpp"},"cmake_args":["-DA=ON"]}}"#),
            Ok(Some(
                r#"{"deb":{"cmake_args":["-DA=ON"],"run_with_one_of":{"rmw_implementation_packages":"rmw_fastrtps_cpp","zz":"b"}}}"#
                    .to_string()
            ))
        );
        assert_eq!(kept(r#"{"rpm":{"run_with_one_of":{}}}"#), Ok(None));
        assert_eq!(
            kept(r#"{"rpm":{"cmake_args":["-DA=ON"],"allow_absolute_rpath":true}}"#),
            Ok(Some(
                r#"{"rpm":{"allow_absolute_rpath":true,"cmake_args":["-DA=ON"]}}"#.to_string()
            ))
        );
        assert_eq!(kept(r#"{"rpm":{"allow_absolute_rpath":false}}"#), Ok(None));
        assert_eq!(kept(r#"{"deb":{"allow_absolute_rpath":false}}"#), Ok(None));
        // Settings that say nothing are no settings.
        assert_eq!(kept(r#"{}"#), Ok(None));
        assert_eq!(kept(r#"{"deb":{"cmake_args":[]}}"#), Ok(None));
        for bad in [
            r#"[]"#,
            r#"{"conda":{"cmake_args":["-DA=ON"]}}"#,
            r#"{"deb":{"patches":["x"]}}"#,
            r#"{"deb":{"cmake_args":"-DA=ON"}}"#,
            r#"{"deb":{"cmake_args":["A=ON"]}}"#,
            r#"{"deb":{"cmake_args":["-DA=B C"]}}"#,
            r#"{"deb":{"cmake_args":["-DA=$(id)"]}}"#,
            r#"{"deb":{"cmake_args":["-DA=%{x}"]}}"#,
            r#"{"deb":{"cmake_args":["-DA=\"b\""]}}"#,
            r#"{"deb":{"cmake_args":["--"]}}"#,
            r#"{"deb":{"cmake_args":[1]}}"#,
            r#"{"deb":{"run_with_one_of":["a=b"]}}"#,
            r#"{"deb":{"run_with_one_of":{"a":"b c"}}}"#,
            r#"{"deb":{"run_with_one_of":{"a b":"c"}}}"#,
            r#"{"deb":{"run_with_one_of":{"a":1}}}"#,
            r#"{"deb":{"run_with_one_of":{"a":"b","a":"c"}}}"#,
            r#"{"deb":{"undefine_macros":["_annotated_build"]}}"#,
            r#"{"deb":{"allow_absolute_rpath":true}}"#,
            r#"{"rpm":{"allow_absolute_rpath":"yes"}}"#,
            r#"{"rpm":{"allow_absolute_rpath":1}}"#,
            r#"{"rpm":{"undefine_macros":["_a b"]}}"#,
            r#"{"rpm":{"undefine_macros":["%{x}"]}}"#,
            r#"{"rpm":{"undefine_macros":["9lives"]}}"#,
        ] {
            assert_eq!(kept(bad), Err(()), "{bad}");
        }
    }

    #[test]
    fn names_versions_and_commits() {
        assert!(is_ros_name("ament_cmake") && is_ros_name("rmw-x"));
        assert!(!is_ros_name("a/b") && !is_ros_name(""));
        assert!(is_version("0.19.1") && !is_version("v1") && !is_version("1-1"));
        assert!(is_commit(&"a".repeat(40)) && is_commit(&"0".repeat(64)));
        assert!(!is_commit(&"A".repeat(40)) && !is_commit("abc"));
        assert!(is_sha256(&"a".repeat(64)) && !is_sha256(&"a".repeat(40)));
        assert!(is_plain_text("https://example.invalid/x.git") && !is_plain_text("a\nb"));
    }
}
