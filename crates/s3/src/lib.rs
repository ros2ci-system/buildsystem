// Copyright 2026 The ros2ci authors
// SPDX-License-Identifier: Apache-2.0

//! Writes objects to storage that speaks the S3 API.
//!
//! Only what the coordinator needs to publish outward is here: put an
//! object from memory or from a file, copy one inside the store, read
//! one back, delete one. Requests are signed with AWS
//! Signature Version 4 and name the bucket in the path, which every
//! S3-compatible store accepts. Nothing here is specific to one provider.

use std::io::Read;
use std::time::{SystemTime, UNIX_EPOCH};

use ci_crypto::{hex_encode, hmac_sha256, sha256};
use ci_http::{percent_encode, Body, Request};
use ci_net::{Connector, Url};

/// The largest object [`Client::get`] reads.
const MAX_GET: usize = 64 * 1024 * 1024;

/// A date and time in UTC.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Utc {
    pub year: u64,
    pub month: u64,
    pub day: u64,
    pub hour: u64,
    pub minute: u64,
    pub second: u64,
}

impl Utc {
    /// The date and time of a number of seconds since 1970.
    pub fn from_unix(seconds: u64) -> Utc {
        let days = seconds / 86400;
        let rest = seconds % 86400;
        // Days since 1970 to a calendar date, for the Gregorian calendar.
        let z = days + 719_468;
        let era = z / 146_097;
        let day_of_era = z % 146_097;
        let year_of_era =
            (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
        let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
        let shifted_month = (5 * day_of_year + 2) / 153;
        let day = day_of_year - (153 * shifted_month + 2) / 5 + 1;
        let month = if shifted_month < 10 {
            shifted_month + 3
        } else {
            shifted_month - 9
        };
        let year = year_of_era + era * 400 + u64::from(month <= 2);
        Utc {
            year,
            month,
            day,
            hour: rest / 3600,
            minute: rest % 3600 / 60,
            second: rest % 60,
        }
    }

    pub fn now() -> Utc {
        Utc::from_unix(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |d| d.as_secs()),
        )
    }

    /// As `2026-12-08T02:11:43Z`.
    pub fn iso(&self) -> String {
        format!(
            "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}Z",
            self.year, self.month, self.day, self.hour, self.minute, self.second
        )
    }

    /// As `20261208`.
    fn date_stamp(&self) -> String {
        format!("{:04}{:02}{:02}", self.year, self.month, self.day)
    }

    /// As `20261208T021143Z`.
    fn time_stamp(&self) -> String {
        format!(
            "{}T{:02}{:02}{:02}Z",
            self.date_stamp(),
            self.hour,
            self.minute,
            self.second
        )
    }
}

/// The keys that sign requests.
#[derive(Clone)]
pub struct Credentials {
    pub access_key: String,
    pub secret_key: String,
}

/// One bucket, or a folder inside one, to write objects into.
#[derive(Clone)]
pub struct Client {
    connector: Connector,
    endpoint: Url,
    /// The path of the bucket and any folder inside it, starting with
    /// `/` and without one at the end.
    base: String,
    region: String,
    credentials: Credentials,
}

impl Client {
    /// `url` is the store's address followed by the bucket and, if
    /// objects go into a folder of it, the folder:
    /// `https://store.example/bucket/folder`.
    pub fn new(
        connector: Connector,
        url: &str,
        region: &str,
        credentials: Credentials,
    ) -> Result<Client, String> {
        let endpoint = Url::parse(url).map_err(|e| e.to_string())?;
        if endpoint.target.contains('?') {
            return Err(format!("{url:?} must not have a query"));
        }
        let segments: Vec<&str> = endpoint
            .target
            .split('/')
            .filter(|s| !s.is_empty())
            .collect();
        if segments.is_empty() {
            return Err(format!("{url:?} must name a bucket after the address"));
        }
        // A bucket or folder name with other characters would have to be
        // encoded here exactly as the store decodes it; none needs them.
        let plain = |segment: &&str| {
            segment
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-._".contains(&b))
        };
        if !segments.iter().all(plain) {
            return Err(format!(
                "{url:?}: bucket and folder names may hold only letters, digits, '-', '.' and '_'"
            ));
        }
        let base = format!("/{}", segments.join("/"));
        if region.is_empty() || credentials.access_key.is_empty() {
            return Err("the region and the access key must not be empty".to_string());
        }
        Ok(Client {
            connector,
            endpoint,
            base,
            region: region.to_string(),
            credentials,
        })
    }

    /// The request path of an object.
    fn path(&self, key: &str) -> Result<String, String> {
        let mut path = self.base.clone();
        for segment in key.split('/') {
            if segment.is_empty() || segment == "." || segment == ".." {
                return Err(format!("{key:?} is not an object name this client writes"));
            }
            path.push('/');
            path.push_str(&percent_encode(segment));
        }
        Ok(path)
    }

    /// Stores an object, replacing any of the same name. `cache_control`
    /// is what the store tells readers about keeping copies; empty for
    /// nothing.
    pub fn put(
        &self,
        key: &str,
        content_type: &str,
        cache_control: &str,
        body: &[u8],
    ) -> Result<(), String> {
        let mut headers = vec![("content-type", content_type)];
        if !cache_control.is_empty() {
            headers.push(("cache-control", cache_control));
        }
        let (status, text) = self.request("PUT", key, &headers, body)?;
        match status {
            200..=299 => Ok(()),
            _ => Err(format!(
                "storing {key}: the store answered {status}: {text}"
            )),
        }
    }

    /// Stores an object read from `body`, which is `size` bytes whose
    /// SHA-256 is `sha256`, in hexadecimal. The store checks the hash,
    /// so a file that is not what it was said to be is refused.
    pub fn put_from(
        &self,
        key: &str,
        content_type: &str,
        cache_control: &str,
        body: &mut dyn Read,
        size: u64,
        sha256: &str,
    ) -> Result<(), String> {
        let path = self.path(key)?;
        let now = Utc::now();
        let host = self.endpoint.host_header();
        let time = now.time_stamp();
        let authorization = self.authorization("PUT", &path, &[], &host, sha256, &now);
        let mut request = Request::new("PUT", &path, &host)
            .header("x-amz-date", &time)
            .header("x-amz-content-sha256", sha256)
            .header("Authorization", &authorization)
            .header("content-type", content_type);
        if !cache_control.is_empty() {
            request = request.header("cache-control", cache_control);
        }
        let mut response = self
            .connector
            .send(&self.endpoint, request.body(Body::Sized(body, size)))
            .map_err(|e| format!("storing {key}: {e}"))?;
        let text = response.body_text(2048).unwrap_or_default();
        match response.status {
            200..=299 => Ok(()),
            status => Err(format!(
                "storing {key}: the store answered {status}: {text}"
            )),
        }
    }

    /// Makes `to` a copy of the object `from`, inside the store, with
    /// what `from` tells readers about itself.
    pub fn copy(&self, from: &str, to: &str) -> Result<(), String> {
        let path = self.path(to)?;
        let source = self.path(from)?;
        let now = Utc::now();
        let payload_hash = hex_encode(&sha256(b""));
        let host = self.endpoint.host_header();
        let time = now.time_stamp();
        let authorization = self.authorization(
            "PUT",
            &path,
            &[("x-amz-copy-source", &source)],
            &host,
            &payload_hash,
            &now,
        );
        let request = Request::new("PUT", &path, &host)
            .header("x-amz-date", &time)
            .header("x-amz-content-sha256", &payload_hash)
            .header("x-amz-copy-source", &source)
            .header("Authorization", &authorization)
            .body(Body::Bytes(b""));
        let mut response = self
            .connector
            .send(&self.endpoint, request)
            .map_err(|e| format!("copying {from} to {to}: {e}"))?;
        let text = response.body_text(2048).unwrap_or_default();
        // A copy that failed part of the way is answered with 200 and an
        // error in the body.
        match response.status {
            200..=299 if !text.contains("<Error>") => Ok(()),
            status => Err(format!(
                "copying {from} to {to}: the store answered {status}: {text}"
            )),
        }
    }

    /// Reads an object back. `None` when there is none of that name.
    pub fn get(&self, key: &str) -> Result<Option<Vec<u8>>, String> {
        let path = self.path(key)?;
        let now = Utc::now();
        let payload_hash = hex_encode(&sha256(b""));
        let host = self.endpoint.host_header();
        let time = now.time_stamp();
        let authorization = self.authorization("GET", &path, &[], &host, &payload_hash, &now);
        let request = Request::new("GET", &path, &host)
            .header("x-amz-date", &time)
            .header("x-amz-content-sha256", &payload_hash)
            .header("Authorization", &authorization);
        let mut response = self
            .connector
            .send(&self.endpoint, request)
            .map_err(|e| format!("reading {key}: {e}"))?;
        match response.status {
            200 => response
                .body_bytes(MAX_GET)
                .map(Some)
                .map_err(|e| format!("reading {key}: {e}")),
            404 => Ok(None),
            status => Err(format!("reading {key}: the store answered {status}")),
        }
    }

    /// Removes an object. Removing one that is not there succeeds.
    pub fn delete(&self, key: &str) -> Result<(), String> {
        let (status, text) = self.request("DELETE", key, &[], b"")?;
        match status {
            200..=299 | 404 => Ok(()),
            _ => Err(format!(
                "removing {key}: the store answered {status}: {text}"
            )),
        }
    }

    /// Sends a signed request and returns the status with the start of
    /// the reply, which says what was wrong when the status is an error.
    fn request(
        &self,
        method: &str,
        key: &str,
        headers: &[(&str, &str)],
        body: &[u8],
    ) -> Result<(u16, String), String> {
        let path = self.path(key)?;
        let now = Utc::now();
        let payload_hash = hex_encode(&sha256(body));
        let host = self.endpoint.host_header();
        let time = now.time_stamp();
        let authorization = self.authorization(method, &path, &[], &host, &payload_hash, &now);
        let mut request = Request::new(method, &path, &host)
            .header("x-amz-date", &time)
            .header("x-amz-content-sha256", &payload_hash)
            .header("Authorization", &authorization);
        for (name, value) in headers {
            request = request.header(name, value);
        }
        if method == "PUT" {
            request = request.body(Body::Bytes(body));
        }
        let mut response = self
            .connector
            .send(&self.endpoint, request)
            .map_err(|e| format!("{key}: {e}"))?;
        let text = response.body_text(2048).unwrap_or_default();
        Ok((response.status, text))
    }

    /// The `Authorization` header of a request: AWS Signature Version 4.
    /// The host, the payload hash and the time are always signed;
    /// `extra` names further headers to sign, in lower case.
    fn authorization(
        &self,
        method: &str,
        path: &str,
        extra: &[(&str, &str)],
        host: &str,
        payload_hash: &str,
        now: &Utc,
    ) -> String {
        let time = now.time_stamp();
        let date = now.date_stamp();
        let mut headers: Vec<(&str, &str)> = vec![
            ("host", host),
            ("x-amz-content-sha256", payload_hash),
            ("x-amz-date", &time),
        ];
        headers.extend_from_slice(extra);
        headers.sort();
        let signed: Vec<&str> = headers.iter().map(|(name, _)| *name).collect();
        let signed = signed.join(";");
        let mut canonical = format!("{method}\n{path}\n\n");
        for (name, value) in &headers {
            canonical.push_str(&format!("{name}:{}\n", value.trim()));
        }
        canonical.push_str(&format!("\n{signed}\n{payload_hash}"));

        let scope = format!("{date}/{}/s3/aws4_request", self.region);
        let to_sign = format!(
            "AWS4-HMAC-SHA256\n{time}\n{scope}\n{}",
            hex_encode(&sha256(canonical.as_bytes()))
        );
        let mut key = hmac_sha256(
            format!("AWS4{}", self.credentials.secret_key).as_bytes(),
            date.as_bytes(),
        );
        for part in [self.region.as_str(), "s3", "aws4_request"] {
            key = hmac_sha256(&key, part.as_bytes());
        }
        let signature = hex_encode(&hmac_sha256(&key, to_sign.as_bytes()));
        format!(
            "AWS4-HMAC-SHA256 Credential={}/{scope},SignedHeaders={signed},Signature={signature}",
            self.credentials.access_key
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn client(url: &str) -> Client {
        Client::new(
            Connector::plain_only(),
            url,
            "us-east-1",
            Credentials {
                access_key: "AKIAIOSFODNN7EXAMPLE".to_string(),
                secret_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".to_string(),
            },
        )
        .unwrap()
    }

    #[test]
    fn dates() {
        let time = Utc::from_unix(1_369_353_600);
        assert_eq!(time.iso(), "2013-05-24T00:00:00Z");
        assert_eq!(time.time_stamp(), "20130524T000000Z");
        assert_eq!(Utc::from_unix(0).iso(), "1970-01-01T00:00:00Z");
        assert_eq!(Utc::from_unix(951_827_696).iso(), "2000-02-29T12:34:56Z");
        assert_eq!(Utc::from_unix(1_796_695_903).iso(), "2026-12-08T02:11:43Z");
    }

    /// The example in the S3 documentation of signing a request for an
    /// object, with the signature it gives.
    #[test]
    fn the_documented_example_signs_the_same() {
        let client = client("http://examplebucket.s3.amazonaws.com/ignored");
        let empty = hex_encode(&sha256(b""));
        let authorization = client.authorization(
            "GET",
            "/test.txt",
            &[("range", "bytes=0-9")],
            "examplebucket.s3.amazonaws.com",
            &empty,
            &Utc::from_unix(1_369_353_600),
        );
        assert_eq!(
            authorization,
            "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request,\
             SignedHeaders=host;range;x-amz-content-sha256;x-amz-date,\
             Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
        );
    }

    #[test]
    fn object_names_become_paths_in_the_bucket() {
        let client = client("http://127.0.0.1:9000/bucket/folder/");
        assert_eq!(
            client.path("data/jobs/12.json").unwrap(),
            "/bucket/folder/data/jobs/12.json"
        );
        assert_eq!(client.path("a b+c").unwrap(), "/bucket/folder/a%20b%2Bc");
        for bad in ["", "/a", "a//b", "a/../b", "a/"] {
            assert!(client.path(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn a_store_address_needs_a_bucket() {
        let credentials = || Credentials {
            access_key: "key".to_string(),
            secret_key: "secret".to_string(),
        };
        for bad in [
            "http://127.0.0.1:9000",
            "http://127.0.0.1:9000/",
            "ftp://x/b",
            "http://x/b%20c",
        ] {
            assert!(
                Client::new(Connector::plain_only(), bad, "r", credentials()).is_err(),
                "{bad:?}"
            );
        }
        assert!(Client::new(Connector::plain_only(), "http://x/b", "", credentials()).is_err());
    }
}
