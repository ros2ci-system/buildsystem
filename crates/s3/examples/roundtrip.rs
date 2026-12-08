// Copyright 2026 The ros2ci authors
// SPDX-License-Identifier: Apache-2.0

//! Stores an object, reads it back and removes it, to check that a store
//! accepts this client. The keys come from the environment:
//!
//!   CI_PUBLISH_ACCESS_KEY=... CI_PUBLISH_SECRET_KEY=... \
//!       cargo run -p ci_s3 --example roundtrip -- <url> <region>

use ci_net::Connector;
use ci_s3::{Client, Credentials};

fn main() -> Result<(), String> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [url, region] = args.as_slice() else {
        return Err("usage: roundtrip <url> <region>".to_string());
    };
    let variable = |name: &str| std::env::var(name).map_err(|_| format!("{name} is not set"));
    let client = Client::new(
        Connector::with_public_roots(None).map_err(|e| e.to_string())?,
        url,
        region,
        Credentials {
            access_key: variable("CI_PUBLISH_ACCESS_KEY")?,
            secret_key: variable("CI_PUBLISH_SECRET_KEY")?,
        },
    )?;
    let name = "roundtrip check/a+b.txt";
    client.put(name, "text/plain; charset=utf-8", "max-age=5", b"hello\n")?;
    let back = client.get(name)?;
    if back.as_deref() != Some(b"hello\n".as_slice()) {
        return Err(format!("read back {back:?}"));
    }
    client.delete(name)?;
    if client.get(name)?.is_some() {
        return Err("the object is still there after removing it".to_string());
    }
    println!("stored, read back and removed {name:?}");
    Ok(())
}
