// Copyright 2026 The ros2ci authors
// SPDX-License-Identifier: Apache-2.0

//! What CI asks of a forge, and GitHub's way of answering.
//!
//! CI itself knows changes, groups and runs. A forge adapter is the one
//! place that knows a forge: it lists the open pull requests of a
//! repository, reads one, and reports a run's state on a commit. The
//! credential it does that with stays in here: the caller names the
//! file it is in, and it is read each time it is used, so that one that
//! is replaced takes effect at once.

use std::path::{Path, PathBuf};

use ci_http::{Body, Request};
use ci_json::Value;
use ci_net::{Connector, Url};

/// Largest answer read from a forge.
const MAX_ANSWER: usize = 16 * 1024 * 1024;

/// The most pages of open pull requests read from one repository.
const MAX_PAGES: usize = 10;

/// A pull request as a forge describes it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Pull {
    pub number: i64,
    /// The commit its head is at.
    pub head: String,
    /// The branch it is to be merged into.
    pub base: String,
    pub title: String,
    pub author: String,
    pub description: String,
    /// Its page on the forge.
    pub url: String,
    pub draft: bool,
    /// `open`, `merged` or `closed`.
    pub state: String,
}

/// The state of a run, as it is reported on a commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Report {
    Pending,
    Passed,
    Failed,
    /// The run could not be made, or was given up.
    Error,
}

/// A forge that CI watches, as the settings give it.
#[derive(Debug, Clone)]
pub struct Forge {
    /// Where its repositories' addresses begin: `https://github.com`.
    pub web: String,
    /// Where its API is: `https://api.github.com`.
    pub api: String,
    /// The file that holds the token it is asked with.
    pub token_file: PathBuf,
    /// How often its repositories are looked at.
    pub poll_seconds: i64,
}

/// Reads a secret from a file that no one but its owner can read.
pub fn read_secret(path: &Path) -> Result<String, String> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(path)
            .map_err(|e| format!("{}: {e}", path.display()))?
            .permissions()
            .mode();
        if mode & 0o077 != 0 {
            return Err(format!(
                "{} can be read by others than its owner (mode {:o}); a secret's file must not be",
                path.display(),
                mode & 0o777
            ));
        }
    }
    let text = std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
    let secret = text.trim();
    let usable = !secret.is_empty() && secret.chars().all(|c| c.is_ascii_graphic());
    match usable {
        true => Ok(secret.to_string()),
        false => Err(format!("{} does not hold a token", path.display())),
    }
}

impl Forge {
    /// The owner and name of a repository of this forge, from its
    /// address, or nothing if the address is not one of its.
    pub fn repository_path(&self, repository: &str) -> Option<String> {
        let rest = repository
            .trim_end_matches('/')
            .trim_end_matches(".git")
            .strip_prefix(self.web.trim_end_matches('/'))?
            .strip_prefix('/')?;
        let plain = |part: &str| {
            !part.is_empty()
                && !part.starts_with('.')
                && part
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || "-_.".contains(c))
        };
        let mut parts = rest.split('/');
        match (parts.next(), parts.next(), parts.next()) {
            (Some(owner), Some(name), None) if plain(owner) && plain(name) => {
                Some(format!("{owner}/{name}"))
            }
            _ => None,
        }
    }

    /// Sends one request to the API and returns the status and the
    /// answer as JSON.
    fn ask(
        &self,
        connector: &Connector,
        method: &str,
        path: &str,
        body: Option<&Value>,
    ) -> Result<(u16, Value), String> {
        let token = read_secret(&self.token_file)?;
        let address = format!("{}{path}", self.api.trim_end_matches('/'));
        let url = Url::parse(&address).map_err(|e| format!("{address}: {e}"))?;
        let host = url.host_header();
        let authorization = format!("Bearer {token}");
        let text = body.map(Value::to_json);
        let mut request = Request::new(method, &url.target, &host)
            .header("User-Agent", "ci-coordinator")
            .header("Accept", "application/vnd.github+json")
            .header("X-GitHub-Api-Version", "2022-11-28")
            .header("Authorization", &authorization);
        if let Some(text) = &text {
            request = request
                .header("Content-Type", "application/json")
                .body(Body::Bytes(text.as_bytes()));
        }
        // The address is said in an error, and never the token.
        let mut response = connector
            .send(&url, request)
            .map_err(|e| format!("{address}: {e}"))?;
        let status = response.status;
        let answer = response
            .body_bytes(MAX_ANSWER)
            .map_err(|e| format!("{address}: {e}"))?;
        let value = match answer.is_empty() {
            true => Value::Null,
            false => ci_json::parse_bytes(&answer).unwrap_or(Value::Null),
        };
        Ok((status, value))
    }

    fn refused(address: &str, status: u16, answer: &Value) -> String {
        let said = answer.get("message").and_then(Value::as_str).unwrap_or("");
        match said.is_empty() {
            true => format!("{address}: the forge answered {status}"),
            false => format!("{address}: the forge answered {status}: {said}"),
        }
    }

    /// The open pull requests of a repository.
    pub fn open_pulls(&self, connector: &Connector, repository: &str) -> Result<Vec<Pull>, String> {
        let path = self
            .repository_path(repository)
            .ok_or_else(|| format!("{repository} is not a repository of {}", self.web))?;
        let mut pulls = Vec::new();
        for page in 1..=MAX_PAGES {
            let target = format!("/repos/{path}/pulls?state=open&per_page=100&page={page}");
            let (status, answer) = self.ask(connector, "GET", &target, None)?;
            if status != 200 {
                return Err(Self::refused(repository, status, &answer));
            }
            let listed = answer
                .as_array()
                .ok_or_else(|| format!("{repository}: the forge's list could not be read"))?;
            for pull in listed {
                pulls
                    .push(read_pull(pull).ok_or_else(|| {
                        format!("{repository}: a pull request could not be read")
                    })?);
            }
            if listed.len() < 100 {
                break;
            }
        }
        Ok(pulls)
    }

    /// One pull request, open or not, or nothing if there is none of
    /// that number.
    pub fn pull(
        &self,
        connector: &Connector,
        repository: &str,
        number: i64,
    ) -> Result<Option<Pull>, String> {
        let path = self
            .repository_path(repository)
            .ok_or_else(|| format!("{repository} is not a repository of {}", self.web))?;
        let (status, answer) = self.ask(
            connector,
            "GET",
            &format!("/repos/{path}/pulls/{number}"),
            None,
        )?;
        match status {
            200 => read_pull(&answer)
                .map(Some)
                .ok_or_else(|| format!("{repository}#{number} could not be read")),
            404 => Ok(None),
            _ => Err(Self::refused(repository, status, &answer)),
        }
    }

    /// Says on a commit how a run stands, with a link to the run.
    pub fn report(
        &self,
        connector: &Connector,
        repository: &str,
        commit: &str,
        report: Report,
        text: &str,
        link: &str,
    ) -> Result<(), String> {
        let path = self
            .repository_path(repository)
            .ok_or_else(|| format!("{repository} is not a repository of {}", self.web))?;
        let state = match report {
            Report::Pending => "pending",
            Report::Passed => "success",
            Report::Failed => "failure",
            Report::Error => "error",
        };
        // GitHub takes at most 140 characters of description.
        let text: String = text.chars().take(140).collect();
        let mut body = vec![
            ("state", Value::from(state)),
            ("context", Value::from("ci")),
            ("description", Value::from(text)),
        ];
        if !link.is_empty() {
            body.push(("target_url", Value::from(link)));
        }
        let (status, answer) = self.ask(
            connector,
            "POST",
            &format!("/repos/{path}/statuses/{commit}"),
            Some(&Value::object(body)),
        )?;
        match status {
            200 | 201 => Ok(()),
            _ => Err(Self::refused(repository, status, &answer)),
        }
    }
}

/// Reads a pull request as GitHub's API gives it.
fn read_pull(value: &Value) -> Option<Pull> {
    let text = |value: &Value, name: &str| {
        value
            .get(name)
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string()
    };
    let head = value.get("head")?.get("sha")?.as_str()?.to_string();
    if head.len() != 40 || !head.chars().all(|c| c.is_ascii_hexdigit()) {
        return None;
    }
    let merged = value.get("merged_at").is_some_and(|at| !at.is_null())
        || value.get("merged").and_then(Value::as_bool) == Some(true);
    let state = match (value.get("state")?.as_str()?, merged) {
        ("open", _) => "open",
        (_, true) => "merged",
        _ => "closed",
    };
    Some(Pull {
        number: value.get("number")?.as_i64()?,
        head,
        base: text(value.get("base")?, "ref"),
        title: text(value, "title"),
        author: value
            .get("user")
            .map_or(String::new(), |user| text(user, "login")),
        description: text(value, "body"),
        url: text(value, "html_url"),
        draft: value.get("draft").and_then(Value::as_bool) == Some(true),
        state: state.to_string(),
    })
}

/// A change that a description names with a `Depends-On:` line.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Named {
    /// The repository's address, as the forge's web address and its
    /// owner and name.
    pub repository: String,
    pub number: i64,
}

/// The changes a description names, and the lines that name nothing
/// that can be read. A line is `Depends-On:` and one of a pull
/// request's address, `owner/repository#number`, or `#number` for one
/// in the same repository. Anything else in a description is left
/// alone: it is text a stranger wrote.
pub fn depends_on(description: &str, web: &str, repository: &str) -> (Vec<Named>, Vec<String>) {
    let web = web.trim_end_matches('/');
    let plain = |part: &str| {
        !part.is_empty()
            && part.len() <= 100
            && !part.starts_with('.')
            && part
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || "-_.".contains(c))
    };
    let number = |text: &str| {
        text.parse::<i64>()
            .ok()
            .filter(|n| *n > 0 && !text.starts_with('+'))
    };
    let mut named = Vec::new();
    let mut unread = Vec::new();
    for line in description.lines() {
        let line = line.trim();
        let Some(key) = line.get(..11) else { continue };
        if !key.eq_ignore_ascii_case("depends-on:") {
            continue;
        }
        let value = line[11..].trim();
        let found = if let Some(rest) = value.strip_prefix('#') {
            number(rest).map(|n| (repository.trim_end_matches(".git").to_string(), n))
        } else if let Some(rest) = value
            .strip_prefix(web)
            .and_then(|rest| rest.strip_prefix('/'))
        {
            // owner/name/pull/number
            let parts: Vec<&str> = rest.trim_end_matches('/').split('/').collect();
            match parts.as_slice() {
                [owner, name, "pull", n] if plain(owner) && plain(name) => {
                    number(n).map(|n| (format!("{web}/{owner}/{name}"), n))
                }
                _ => None,
            }
        } else {
            value.split_once('#').and_then(|(path, n)| {
                let (owner, name) = path.split_once('/')?;
                (plain(owner) && plain(name)).then_some(())?;
                number(n).map(|n| (format!("{web}/{owner}/{name}"), n))
            })
        };
        match found {
            Some((repository, number)) => {
                let one = Named { repository, number };
                if !named.contains(&one) {
                    named.push(one);
                }
            }
            None => unread.push(line.chars().take(120).collect()),
        }
    }
    (named, unread)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn forge() -> Forge {
        Forge {
            web: "https://github.com".to_string(),
            api: "https://api.github.com".to_string(),
            token_file: PathBuf::from("/nonexistent"),
            poll_seconds: 60,
        }
    }

    #[test]
    fn a_repository_of_a_forge_is_told_by_its_address() {
        let forge = forge();
        assert_eq!(
            forge.repository_path("https://github.com/ros2/rcutils.git"),
            Some("ros2/rcutils".to_string())
        );
        assert_eq!(
            forge.repository_path("https://github.com/ros2/rcutils/"),
            Some("ros2/rcutils".to_string())
        );
        for other in [
            "https://gitlab.com/ros2/rcutils",
            "https://github.com/ros2",
            "https://github.com/ros2/rcutils/pull/1",
            "https://github.com.evil.example/ros2/rcutils",
            "https://github.com/../rcutils",
        ] {
            assert_eq!(forge.repository_path(other), None, "{other}");
        }
    }

    #[test]
    fn a_description_names_changes_with_depends_on_lines() {
        let description = "Fixes the thing.\n\nDepends-On: https://github.com/ros2/rcl/pull/12\n\
            depends-on: ros2/rclcpp#34\r\nDepends-On: #5\nDepends-On: ros2/rcl#12\n\
            See also Depends-On: ros2/x#1 in the text.\n\
            Depends-On: https://evil.example/ros2/rcl/pull/1\nDepends-On: ros2/rcl#0\n\
            Depends-On: ros2/rcl#12 and more\nDepends-On:";
        let (named, unread) = depends_on(
            description,
            "https://github.com",
            "https://github.com/ros2/rcutils",
        );
        let named: Vec<String> = named
            .iter()
            .map(|n| format!("{}#{}", n.repository, n.number))
            .collect();
        assert_eq!(
            named,
            [
                "https://github.com/ros2/rcl#12",
                "https://github.com/ros2/rclcpp#34",
                "https://github.com/ros2/rcutils#5",
            ]
        );
        assert_eq!(
            unread,
            [
                "Depends-On: https://evil.example/ros2/rcl/pull/1",
                "Depends-On: ros2/rcl#0",
                "Depends-On: ros2/rcl#12 and more",
                "Depends-On:",
            ]
        );
        assert_eq!(
            depends_on(
                "No links here.",
                "https://github.com",
                "https://github.com/a/b"
            ),
            (Vec::new(), Vec::new())
        );
    }

    #[test]
    fn a_pull_request_is_read_from_what_github_says() {
        let pull = |extra: &str| {
            ci_json::parse(&format!(
                r#"{{"number": 7, "state": "open", "title": "Fix it", "body": "Depends-On: #5",
                    "html_url": "https://github.com/o/r/pull/7", "draft": true,
                    "user": {{"login": "someone"}}, "base": {{"ref": "rolling"}},
                    "head": {{"sha": "{}"}}{extra}}}"#,
                "a".repeat(40)
            ))
            .unwrap()
        };
        let read = read_pull(&pull("")).unwrap();
        assert_eq!(read.number, 7);
        assert_eq!(read.head, "a".repeat(40));
        assert_eq!(
            (read.base.as_str(), read.author.as_str()),
            ("rolling", "someone")
        );
        assert!(read.draft);
        assert_eq!(read.state, "open");
        let closed = pull("").to_json().replace("\"open\"", "\"closed\"");
        assert_eq!(
            read_pull(&ci_json::parse(&closed).unwrap()).unwrap().state,
            "closed"
        );
        let merged = closed.replace(
            "\"draft\"",
            "\"merged_at\":\"2026-12-01T00:00:00Z\",\"draft\"",
        );
        assert_eq!(
            read_pull(&ci_json::parse(&merged).unwrap()).unwrap().state,
            "merged"
        );
        // A body that is null is no description.
        let null = pull("").to_json().replace("\"Depends-On: #5\"", "null");
        assert_eq!(
            read_pull(&ci_json::parse(&null).unwrap())
                .unwrap()
                .description,
            ""
        );
        assert!(read_pull(&ci_json::parse(r#"{"number": 7}"#).unwrap()).is_none());
    }

    #[cfg(unix)]
    #[test]
    fn a_secret_that_others_can_read_is_refused() {
        use std::os::unix::fs::PermissionsExt;
        let path = std::env::temp_dir().join(format!("ros2ci-secret-{}", std::process::id()));
        std::fs::write(&path, "a-token\n").unwrap();
        let set = |mode| std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode));
        set(0o644).unwrap();
        assert!(read_secret(&path).unwrap_err().contains("read by others"));
        set(0o600).unwrap();
        assert_eq!(read_secret(&path).unwrap(), "a-token");
        std::fs::write(&path, "\n").unwrap();
        assert!(read_secret(&path).is_err());
        let _ = std::fs::remove_file(&path);
    }
}
