// Copyright 2026 The ros2ci authors
// SPDX-License-Identifier: Apache-2.0

//! Package repositories in the store, for apt and dnf clients to read
//! from wherever the site is read.
//!
//! The store has no links and no renaming, and it replaces one object at
//! a time. So each stage that is published is a whole repository of its
//! own there, with its own copy of every package file, and a change to a
//! stage is stored in the order a client reads it backwards: the package
//! files, then the parts of the index that are named by their hash, and
//! the signed top of the index last. Until the top is replaced a client
//! sees the stage as it was, and everything the old top names is still
//! there; from then on it sees the new one, and everything that names is
//! there already. What the new stage no longer names is removed after
//! that, and a package file only a while after.
//!
//! What the store holds is recorded in the database, so that bringing a
//! stage up to date asks the store for nothing and sends only what
//! changed.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

use ci_crypto::{hex_encode, sha256};

use super::Coordinator;
use crate::repo::{Format, Repository, Stage};

/// A file whose name is the hash of what it holds, or that is never
/// written a second time: readers may keep it for good.
const CACHE_FOREVER: &str = "max-age=31536000, immutable";
/// A file that changes under its name. A reader asks each time whether
/// it has changed: a build that is queued because the index lists what
/// it needs must not be shown an older index.
const CACHE_NEVER: &str = "no-cache";

/// How many package files are sent at once.
const SENDERS: usize = 8;

/// What bringing a stage up to date sent and removed.
#[derive(Debug, Default, Clone, Copy)]
pub struct Sent {
    pub uploaded: usize,
    pub copied: usize,
    pub index: usize,
    pub removed: usize,
    pub bytes: u64,
}

impl Sent {
    fn add(&mut self, other: Sent) {
        self.uploaded += other.uploaded;
        self.copied += other.copied;
        self.index += other.index;
        self.removed += other.removed;
        self.bytes += other.bytes;
    }
}

/// When a part of the index is stored, counted from the first, and what
/// readers are told about keeping it. The tops are last, in the order
/// they are written on disk.
fn index_part(format: Format, path: &str) -> (u8, &'static str) {
    let name = path.rsplit('/').next().unwrap_or(path);
    match (format, name) {
        (Format::Apt, "Release") => (2, CACHE_NEVER),
        (Format::Apt, "Release.gpg") => (3, CACHE_NEVER),
        (Format::Apt, "InRelease") => (4, CACHE_NEVER),
        (Format::Rpm, "repomd.xml.asc") => (2, CACHE_NEVER),
        (Format::Rpm, "repomd.xml") => (3, CACHE_NEVER),
        (Format::Apt, _) if path.contains("/by-hash/") => (0, CACHE_FOREVER),
        (Format::Rpm, _) if path.contains("/repodata/") => (0, CACHE_FOREVER),
        // The key, and the parts of an apt index under their plain names.
        _ => (1, CACHE_NEVER),
    }
}

/// The order the parts of an index are stored in. The tops come last,
/// and the files of one top one after the other: a top and its
/// signature are two objects, and a client that reads one of them
/// before the change and the other after it refuses the index, so no
/// other object is stored between them.
fn store_order(format: Format, path: &str) -> (u8, String, u8) {
    let (place, _) = index_part(format, path);
    if place < 2 {
        return (place, path.to_string(), 0);
    }
    let directory = path.rsplit_once('/').map_or("", |(directory, _)| directory);
    (2, directory.to_string(), place)
}

fn content_type(path: &str) -> &'static str {
    let name = path.rsplit('/').next().unwrap_or(path);
    match name.rsplit_once('.').map_or("", |(_, extension)| extension) {
        "deb" | "ddeb" | "udeb" => "application/vnd.debian.binary-package",
        "rpm" => "application/x-rpm",
        "xml" => "application/xml",
        "asc" | "gpg" | "dsc" | "changes" | "buildinfo" => "text/plain; charset=utf-8",
        // The parts of an apt index, under their own names or their hash.
        "" => "text/plain; charset=utf-8",
        _ => "application/octet-stream",
    }
}

/// The files of a stage's index on disk, relative to the stage. The
/// directories that are links lead to the package files, which are not
/// part of the index, and a name with a dot in front is being written.
fn index_files(directory: &Path, prefix: &str, found: &mut Vec<String>) -> io::Result<()> {
    for entry in fs::read_dir(directory)? {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with('.') {
            continue;
        }
        let kind = entry.file_type()?;
        let path = format!("{prefix}{name}");
        if kind.is_dir() {
            index_files(&entry.path(), &format!("{path}/"), found)?;
        } else if kind.is_file() {
            found.push(path);
        }
    }
    Ok(())
}

impl Coordinator {
    /// Whether this stage of every repository goes to the store.
    pub(super) fn is_stored(&self, stage: Stage) -> bool {
        self.publisher.is_some() && self.settings.stored_stages.contains(&stage)
    }

    /// Brings the store's copy of every stage of a repository that is
    /// behind up to date. The caller holds the lock on publishing, so
    /// the index on disk does not change meanwhile.
    pub(super) fn store_repository(&self, repository: &Repository) -> Result<(), String> {
        let name = repository.name.as_str();
        let mut stages = self.db.unstored_stages(name).map_err(|e| e.to_string())?;
        stages.retain(|stage| self.is_stored(*stage));
        // Building first: what the other stages list, it has listed,
        // and they then copy from it inside the store.
        stages.sort();
        let mut sent = Sent::default();
        let started = std::time::Instant::now();
        for stage in &stages {
            let stage_sent = self
                .store_stage(repository, *stage)
                .map_err(|e| format!("storing {name}/{}: {e}", stage.as_str()))?;
            self.db
                .stage_stored(name, *stage)
                .map_err(|e| e.to_string())?;
            sent.add(stage_sent);
        }
        let took = started.elapsed();
        if sent.uploaded + sent.copied > 0 {
            eprintln!(
                "stored {name}: {} files sent ({} bytes), {} copied, {} parts of the index, {} removed, in {} ms",
                sent.uploaded,
                sent.bytes,
                sent.copied,
                sent.index,
                sent.removed,
                took.as_millis()
            );
        }
        Ok(())
    }

    /// Brings the store's copy of every stage that is behind up to
    /// date. For the publisher's step: a stage is behind when the store
    /// failed while it was written, or when stages were first told to
    /// go to the store.
    pub fn store_what_is_behind(&self) -> Result<(), String> {
        if self.publisher.is_none() || self.settings.stored_stages.is_empty() {
            return Ok(());
        }
        let mut names: Vec<String> = self
            .db
            .unstored()
            .map_err(|e| e.to_string())?
            .into_iter()
            .filter(|(_, stage)| self.is_stored(*stage))
            .map(|(name, _)| name)
            .collect();
        names.dedup();
        for name in names {
            let _guard = self.publishing.lock().unwrap_or_else(|e| e.into_inner());
            let Some(repository) = self.db.repository(&name).map_err(|e| e.to_string())? else {
                continue;
            };
            // A stage whose index is still to be written is stored when
            // it is written.
            if !self
                .db
                .stale_stages(&name)
                .map_err(|e| e.to_string())?
                .is_empty()
            {
                continue;
            }
            self.store_repository(&repository)?;
        }
        Ok(())
    }

    fn store_stage(&self, repository: &Repository, stage: Stage) -> Result<Sent, String> {
        let publisher = self.publisher.as_ref().expect("checked by is_stored");
        let client = publisher.client();
        let name = repository.name.as_str();
        let db = |e: ci_postgres::Error| e.to_string();
        // In the store as on disk: under the name it is served as,
        // with its release's directory if it has one.
        let repositories = self.settings.data_dir.join("repos");
        let root = repository.files_root(&repositories);
        let stage_root = repository.stage_root(&repositories, stage);
        let key = |path: &str| format!("repos/{}/{path}", repository.stage_path(stage));
        let mut sent = Sent::default();

        let have: HashMap<String, crate::db::StoredObject> = self
            .db
            .stored_objects(name, stage)
            .map_err(db)?
            .into_iter()
            .map(|object| (object.path.clone(), object))
            .collect();

        // The package files first. Each is recorded as it arrives, so
        // that what was sent before a failure is not sent again.
        let packages = self.db.stage_packages(name, stage).map_err(db)?;
        let missing: Vec<&(String, String, i64)> = packages
            .iter()
            .filter(|(path, hash, _)| have.get(path).is_none_or(|object| object.sha256 != *hash))
            .collect();
        let next = AtomicUsize::new(0);
        let failed: Mutex<Option<String>> = Mutex::new(None);
        let counts: Mutex<Sent> = Mutex::new(Sent::default());
        let send = |path: &str, hash: &str, size: i64| -> Result<bool, String> {
            // Another stage's copy in the store is as good as the file,
            // and copying it there sends nothing.
            if let Some(other) = self.db.stage_storing(name, stage, path, hash).map_err(db)? {
                let from = format!("repos/{}/{path}", repository.stage_path(other));
                if client.copy(&from, &key(path)).is_ok() {
                    return Ok(true);
                }
            }
            let file_path = root.join(path);
            let mut file = fs::File::open(&file_path)
                .map_err(|e| format!("cannot read {}: {e}", file_path.display()))?;
            client.put_from(
                &key(path),
                content_type(path),
                CACHE_FOREVER,
                &mut file,
                size as u64,
                hash,
            )?;
            Ok(false)
        };
        std::thread::scope(|scope| {
            for _ in 0..SENDERS.min(missing.len()) {
                scope.spawn(|| loop {
                    let index = next.fetch_add(1, Ordering::SeqCst);
                    let Some((path, hash, size)) = missing.get(index) else {
                        return;
                    };
                    if failed.lock().unwrap_or_else(|e| e.into_inner()).is_some() {
                        return;
                    }
                    let result = send(path, hash, *size).and_then(|copied| {
                        self.db
                            .object_stored(name, stage, path, hash, true)
                            .map_err(db)?;
                        Ok(copied)
                    });
                    match result {
                        Ok(copied) => {
                            let mut counts = counts.lock().unwrap_or_else(|e| e.into_inner());
                            if copied {
                                counts.copied += 1;
                            } else {
                                counts.uploaded += 1;
                                counts.bytes += *size as u64;
                            }
                        }
                        Err(message) => {
                            failed
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .get_or_insert(message);
                            return;
                        }
                    }
                });
            }
        });
        sent.add(counts.into_inner().unwrap_or_else(|e| e.into_inner()));
        if let Some(message) = failed.into_inner().unwrap_or_else(|e| e.into_inner()) {
            return Err(message);
        }
        // A file the stage lists again before it was removed stays.
        let wanted: HashSet<&str> = packages.iter().map(|(path, _, _)| path.as_str()).collect();
        let back: Vec<&str> = have
            .values()
            .filter(|o| {
                o.package && o.unlisted_seconds.is_some() && wanted.contains(o.path.as_str())
            })
            .map(|o| o.path.as_str())
            .collect();
        self.db
            .objects_listed(name, stage, &back, true)
            .map_err(db)?;

        // Then the index as it is on disk, its tops last.
        let mut index = Vec::new();
        index_files(&stage_root, "", &mut index)
            .map_err(|e| format!("cannot read {}: {e}", stage_root.display()))?;
        // An apt stage holds the indexes of every suite served under
        // the name; each repository stores its own.
        index.retain(|path| repository.owns_index_file(path));
        index.sort_by_key(|path| store_order(repository.format, path));
        for path in &index {
            let file_path = stage_root.join(path);
            let body = fs::read(&file_path)
                .map_err(|e| format!("cannot read {}: {e}", file_path.display()))?;
            let hash = hex_encode(&sha256(&body));
            if have.get(path).is_some_and(|object| object.sha256 == hash) {
                continue;
            }
            let (_, cache) = index_part(repository.format, path);
            client.put(&key(path), content_type(path), cache, &body)?;
            self.db
                .object_stored(name, stage, path, &hash, false)
                .map_err(db)?;
            sent.index += 1;
        }

        // Last, what the stage no longer names. A part of the index
        // that is gone from the disk was kept there for as long as a
        // reader may still ask for it. A package file is kept here for
        // a while from when the stage stopped listing it.
        let on_disk: HashSet<&str> = index.iter().map(String::as_str).collect();
        let mut unlisted = Vec::new();
        for object in have.values() {
            let path = object.path.as_str();
            let remove = if object.package {
                if wanted.contains(path) {
                    continue;
                }
                match object.unlisted_seconds {
                    Some(age) => age >= self.settings.superseded_kept_seconds,
                    None => {
                        unlisted.push(path);
                        self.settings.superseded_kept_seconds == 0
                    }
                }
            } else {
                !on_disk.contains(path)
            };
            if remove {
                client.delete(&key(path))?;
                self.db.object_removed(name, stage, path).map_err(db)?;
                sent.removed += 1;
            }
        }
        self.db
            .objects_listed(name, stage, &unlisted, false)
            .map_err(db)?;
        Ok(sent)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_tops_of_an_index_are_stored_last() {
        let mut apt = vec![
            "dists/resolute/InRelease",
            "dists/resolute/Release.gpg",
            "dists/resolute/main/binary-amd64/Packages",
            "key.asc",
            "dists/resolute/Release",
            "dists/resolute/main/binary-amd64/by-hash/SHA256/00ff",
        ];
        apt.sort_by_key(|path| store_order(Format::Apt, path));
        assert_eq!(
            apt,
            [
                "dists/resolute/main/binary-amd64/by-hash/SHA256/00ff",
                "dists/resolute/main/binary-amd64/Packages",
                "key.asc",
                "dists/resolute/Release",
                "dists/resolute/Release.gpg",
                "dists/resolute/InRelease",
            ]
        );
        let mut rpm = vec![
            "x86_64/repodata/repomd.xml",
            "SRPMS/repodata/repomd.xml",
            "x86_64/repodata/repomd.xml.asc",
            "SRPMS/repodata/repomd.xml.asc",
            "x86_64/repodata/00ff-primary.xml",
            "key.asc",
        ];
        rpm.sort_by_key(|path| store_order(Format::Rpm, path));
        assert_eq!(
            rpm,
            [
                "x86_64/repodata/00ff-primary.xml",
                "key.asc",
                // Each signature directly before what it signs.
                "SRPMS/repodata/repomd.xml.asc",
                "SRPMS/repodata/repomd.xml",
                "x86_64/repodata/repomd.xml.asc",
                "x86_64/repodata/repomd.xml",
            ]
        );
    }

    #[test]
    fn only_what_never_changes_may_be_kept_by_readers() {
        for (format, path, forever) in [
            (Format::Apt, "dists/r/main/source/by-hash/SHA256/ab", true),
            (Format::Apt, "dists/r/main/source/Sources", false),
            (Format::Apt, "dists/r/InRelease", false),
            (Format::Apt, "key.asc", false),
            (Format::Rpm, "SRPMS/repodata/ab-other.xml", true),
            (Format::Rpm, "SRPMS/repodata/repomd.xml", false),
            (Format::Rpm, "SRPMS/repodata/repomd.xml.asc", false),
        ] {
            assert_eq!(
                index_part(format, path).1 == CACHE_FOREVER,
                forever,
                "{path}"
            );
        }
    }

    #[test]
    fn files_are_given_their_types() {
        assert_eq!(
            content_type("pool/amd64/x/1-1/x_1-1_amd64.deb"),
            "application/vnd.debian.binary-package"
        );
        assert_eq!(
            content_type("x86_64/Packages/x/1/x.rpm"),
            "application/x-rpm"
        );
        assert_eq!(
            content_type("dists/r/InRelease"),
            "text/plain; charset=utf-8"
        );
        assert_eq!(content_type("a/repodata/ab-primary.xml"), "application/xml");
        assert_eq!(content_type("pool/x/x.tar.gz"), "application/octet-stream");
    }
}
