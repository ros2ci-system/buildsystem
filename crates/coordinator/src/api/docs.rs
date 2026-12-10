// Copyright 2026 The ros2ci authors
// SPDX-License-Identifier: Apache-2.0

//! The documentation of packages.
//!
//! The target that also builds documentation runs rosdoc2 in each
//! package build and leaves the pages as one tar file among the job's
//! outputs. When the build is published, the pages are unpacked under
//! `docs` in the data directory, one directory for each package, taking
//! the place of what an earlier build left.
//!
//! They can be published to a store, which is given on its own and must
//! not be where the site is. The pages are HTML and scripts made from a
//! package's source by a build job. Served from the site's own address
//! they could read what the site keeps in a visitor's browser, the
//! token among it. A browser keeps another address apart.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

use ci_http::server::Response;
use ci_json::Value;

use super::publish::{content_type, files_below};
use super::{is_label, json_ok, Coordinator, Reject};
use crate::db::JobStatus;

/// What readers are told about keeping a page: a rebuild replaces it.
const CACHE_DOCS: &str = "max-age=300";

/// How many packages have their pages stored in one step of the
/// publisher, so that a step after a large rebuild does not take long.
const PACKAGES_A_STEP: usize = 10;

/// Whether a name can be a directory of documentation.
fn is_package(name: &str) -> bool {
    !name.is_empty()
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

impl Coordinator {
    fn docs_dir(&self, rosdistro: &str) -> PathBuf {
        self.settings.data_dir.join("docs").join(rosdistro)
    }

    /// Takes in the documentation a build left, if it left any. Returns
    /// how many files it holds.
    pub(super) fn take_docs(
        &self,
        rosdistro: &str,
        package: &str,
        version: &str,
        job: &JobStatus,
    ) -> Result<Option<usize>, String> {
        if !is_label(rosdistro) || !is_package(package) {
            return Err(format!("{rosdistro} {package} cannot name documentation"));
        }
        let name = format!("docs/{package}.tar");
        if !job.artifacts.iter().any(|artifact| artifact.path == name) {
            return Ok(None);
        }
        let archive = self.artifact_dir(job.id, job.attempt).join(&name);
        let directory = self.docs_dir(rosdistro);
        let new = directory.join(format!(".new-{package}"));
        let _ = fs::remove_dir_all(&new);
        fs::create_dir_all(&new).map_err(|e| format!("cannot create {}: {e}", new.display()))?;
        let unpacked = fs::File::open(&archive)
            .map_err(|e| e.to_string())
            .and_then(|file| {
                ci_tar::Archive::new(std::io::BufReader::new(file))
                    .unpack(&new)
                    .map_err(|e| e.to_string())
            });
        let files: Vec<PathBuf> = match unpacked {
            Ok(files) if new.join("index.html").is_file() => files,
            Ok(_) => {
                let _ = fs::remove_dir_all(&new);
                return Err(format!("{name} of job {} has no index.html", job.id));
            }
            Err(message) => {
                let _ = fs::remove_dir_all(&new);
                return Err(format!(
                    "{name} of job {} cannot be unpacked: {message}",
                    job.id
                ));
            }
        };
        let bytes: u64 = files
            .iter()
            .filter_map(|file| fs::metadata(new.join(file)).ok())
            .map(|metadata| metadata.len())
            .sum();
        let place = directory.join(package);
        let _ = fs::remove_dir_all(&place);
        fs::rename(&new, &place).map_err(|e| format!("cannot write {}: {e}", place.display()))?;
        self.db
            .docs_taken(
                rosdistro,
                package,
                version,
                job.id,
                files.len() as i64,
                bytes as i64,
            )
            .map_err(|e| e.to_string())?;
        Ok(Some(files.len()))
    }

    /// Stores the pages of the packages whose documentation changed
    /// since it was last stored, a few packages at a time. Returns how
    /// many objects it stored.
    pub fn store_docs(&self) -> Result<usize, String> {
        let Some(client) = &self.docs_store else {
            return Ok(0);
        };
        let mut objects = 0;
        let waiting = self
            .db
            .package_docs()
            .map_err(|e| e.to_string())?
            .into_iter()
            .filter(|docs| !docs.stored)
            .take(PACKAGES_A_STEP);
        for docs in waiting {
            let directory = self.docs_dir(&docs.rosdistro).join(&docs.package);
            let mut files = Vec::new();
            files_below(&directory, "", &mut files)
                .map_err(|e| format!("cannot read {}: {e}", directory.display()))?;
            let key = |file: &str| format!("{}/{}/{file}", docs.rosdistro, docs.package);
            // The front page last, so that it never leads to a page that
            // is not there yet.
            files.sort_by_key(|file| (file == "index.html", file.clone()));
            for file in &files {
                let body = fs::read(Path::new(&directory).join(file))
                    .map_err(|e| format!("cannot read {}/{file}: {e}", directory.display()))?;
                client.put(&key(file), content_type(file), CACHE_DOCS, &body)?;
                objects += 1;
            }
            let now: BTreeSet<&str> = files.iter().map(String::as_str).collect();
            for gone in docs.stored_files.lines().filter(|file| !now.contains(file)) {
                client.delete(&key(gone))?;
            }
            self.db
                .docs_stored(
                    &docs.rosdistro,
                    &docs.package,
                    docs.job_id,
                    &files.join("\n"),
                )
                .map_err(|e| e.to_string())?;
        }
        Ok(objects)
    }

    /// The documentation held, for the site: which packages have it,
    /// and of which version.
    pub(super) fn docs_document(&self) -> Result<Value, String> {
        let mut rosdistros: Vec<(String, Vec<(String, Value)>)> = Vec::new();
        for docs in self.db.package_docs().map_err(|e| e.to_string())? {
            // Only what a reader can open: with a store, what it holds.
            if self.docs_store.is_some() && docs.stored_files.is_empty() {
                continue;
            }
            if rosdistros
                .last()
                .is_none_or(|(name, _)| *name != docs.rosdistro)
            {
                rosdistros.push((docs.rosdistro.clone(), Vec::new()));
            }
            let (_, packages) = rosdistros.last_mut().expect("pushed above");
            packages.push((docs.package, Value::from(docs.version)));
        }
        Ok(Value::object([
            (
                "docs_url",
                self.settings
                    .docs_url
                    .as_deref()
                    .map_or(Value::Null, Value::from),
            ),
            (
                "rosdistros",
                Value::Object(
                    rosdistros
                        .into_iter()
                        .map(|(name, packages)| (name, Value::Object(packages)))
                        .collect(),
                ),
            ),
        ]))
    }

    pub(super) fn list_docs(&self) -> Result<Response, Reject> {
        let docs = self
            .db
            .package_docs()?
            .into_iter()
            .map(|docs| {
                Value::object([
                    ("rosdistro", Value::from(docs.rosdistro)),
                    ("package", Value::from(docs.package)),
                    ("version", Value::from(docs.version)),
                    ("job_id", Value::Int(docs.job_id)),
                    ("files", Value::Int(docs.files)),
                    ("bytes", Value::Int(docs.bytes)),
                    ("taken_at", Value::from(docs.taken_at)),
                    ("stored", Value::Bool(docs.stored)),
                ])
            })
            .collect();
        Ok(json_ok(Value::object([("docs", Value::Array(docs))])))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_package_names_name_documentation() {
        for good in ["rclcpp", "ament_cmake_core", "tf2"] {
            assert!(is_package(good), "{good}");
        }
        for bad in ["", "..", "a/b", "Rclcpp", "a-b", ".new-x"] {
            assert!(!is_package(bad), "{bad}");
        }
    }
}
