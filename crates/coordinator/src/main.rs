// Copyright 2026 The ros2ci authors
// SPDX-License-Identifier: Apache-2.0

//! The coordinator: holds the job queue in PostgreSQL and hands jobs to
//! workers.
//!
//! It keeps no state of its own. Everything is in the database or in the
//! data directory, so stopping and starting it delays jobs but loses
//! nothing.

mod api;
mod db;
mod forge;
mod gitrefs;
mod repo;

use std::net::TcpListener;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use api::{Coordinator, Settings};
use ci_net::{Acceptor, Stream};

const USAGE: &str = "\
Usage: ci-coordinator --data-dir <dir> [options]

The database is named by the CI_DATABASE_URL environment variable, as
postgres://user:password@host:port/database. It is not a command-line
option, so that the password does not show in the process list.

  --data-dir <dir>           Where logs and artifacts are stored. On first
                             start, the first admin token is written here as
                             the file admin-token.
  --worker-listen <addr>     Address for the worker API. Default 0.0.0.0:8443.
  --admin-listen <addr>      Address for the admin API. Default 127.0.0.1:8444.
                             Every call needs a token, and the class of the
                             token decides what it may do.
  --admin-tls-cert <file>    Certificate chain for the admin API, in PEM.
  --admin-tls-key <file>     Its private key, in PEM. Without these two the
                             admin API is plain HTTP, for local use only:
                             tokens would cross the network in the clear.
  --admin-refused-per-minute <n>
                             After this many calls of the admin API from
                             one address were refused for want of a valid
                             token, its connections are closed unanswered
                             until a minute after the first. Default 10.
  --admin-connections-per-source <n>
                             How many connections to the admin API one
                             address may have open at once. Default 8.
  --tls-cert <file>          Certificate chain for the worker API, in PEM.
  --tls-key <file>           Its private key, in PEM. Without these two the
                             worker API is plain HTTP, for local use only.
  --repo-listen <addr>       Address to serve the package repositories on,
                             read-only, over plain HTTP. Their indexes are
                             signed, which is what clients check. Not
                             served unless given.
  --signing-key <file>       The key that signs repository indexes, as
                             the ci-admin generate-signing-key command writes it.
                             Without it nothing can be published.
  --reconcile-interval-seconds <n>
                             How often the reconciler takes a step.
                             Default 5.
  --main-records-kept <n>    How many of the last promotions of main keep
                             their packages stored, so that main can be
                             set back to them. Default 3.
  --publish-url <url>        Publish the state outward, for the site to read:
                             the address of storage that speaks the S3 API,
                             followed by the bucket and, if wanted, a folder
                             in it, as https://store.example/bucket/folder.
                             The keys are read from the CI_PUBLISH_ACCESS_KEY
                             and CI_PUBLISH_SECRET_KEY environment variables.
                             Nothing is published unless this is given.
  --publish-region <name>    The region the store expects in signatures.
                             Default us-east-1.
  --docs-publish-url <url>   Where to store the documentation of packages,
                             as --publish-url: a bucket, or a folder of
                             one. It uses the same keys and region. It
                             must not be inside --publish-url.
  --docs-url <url>           The address readers find that documentation
                             at. It must be another address than
                             --site-url: the pages are made from the
                             packages' sources, and a page at the site's
                             address could read a visitor's token.
  --publish-stages <list>    The stages of every package repository to
                             store beside what is published, separated by
                             commas: building, testing, main. Each is a
                             whole repository under repos/<name>/<stage>.
                             Needs --publish-url and --signing-key. With
                             building in the list, no build is queued
                             until the store has what it depends on.
  --superseded-kept-seconds <n>
                             How long the store keeps a package file after
                             its stage stopped listing it. Default 3600.
  --publish-interval-seconds <n>
                             How often what has changed is published.
                             Default 10.
  --site-dir <dir>           The files of the site, stored beside what is
                             published each time the coordinator starts.
  --health-interval-seconds <n>
                             How often the coordinator samples itself and
                             the database. A day of samples is kept.
                             Default 60.
  --otlp-url <url>           Also send each sample, and what the workers say
                             of their machines, to a metrics backend as OTLP
                             over HTTP in JSON. Give the address without
                             /v1/metrics, as http://collector:4318. If the
                             CI_OTLP_AUTHORIZATION environment variable is
                             set, it is sent as the Authorization header.
  --alert-url <url>          Tell this webhook when something is wrong and
                             when it is right again: an HTTP POST of one
                             JSON document. May be given more than once.
                             If the CI_ALERT_AUTHORIZATION environment
                             variable is set, it is sent as the
                             Authorization header. If CI_ALERT_SECRET is
                             set, the X-Ros2ci-Signature header holds
                             sha256= and the HMAC-SHA256 of the body under
                             that secret, in hexadecimal.
  --alert-after-seconds <n>  How long a problem stands before it is
                             announced. Default 60.
  --alert-clear-after-seconds <n>
                             How long a problem is gone before it is
                             announced as cleared. Default 60.
  --alert-remind-seconds <n> How often a problem that still stands is
                             announced again; 0 for never. Default 86400.
  --alert-alive-seconds <n>  Also send an alive event this often, so that
                             the receiver can tell when the coordinator
                             has stopped; 0 for never. Default 0.
  --site-url <url>           The public address of the site, sent with
                             every alert. Pages from this address, and from
                             no other, may call the admin API from a
                             browser.
  --api-url <url>            The address of the admin API as the site's
                             visitors reach it, as https://api.example.org.
                             It is published for the site, whose controls
                             send their calls there. Without it the site
                             has no controls.
  --machine-history-seconds <n>
                             How often the history of each worker's
                             machine is published. Default 300.
  --ca-file <file>           More certificate authorities to trust, in PEM,
                             beside the public ones, when the coordinator
                             calls an https:// address: a forge, the
                             store, a metrics backend or a webhook.
  --lease-seconds <n>        How long a job stays claimed without a Report.
                             Default 60.
  --report-interval-seconds <n>
                             How often workers report. Default 10.
  --claim-interval-seconds <n>
                             How often idle workers ask for a job. Default 3.
  --max-infrastructure-failures <n>
                             Give up on a job after this many. Default 3.
  --retry-backoff-seconds <n>
                             Delay before the first retry; it doubles each
                             time. Default 30.
  --database-connections <n> How many connections to the database may be
                             open at once. Default 8.
";

struct Options {
    data_dir: PathBuf,
    worker_listen: String,
    admin_listen: String,
    tls_cert: Option<PathBuf>,
    tls_key: Option<PathBuf>,
    admin_tls_cert: Option<PathBuf>,
    admin_tls_key: Option<PathBuf>,
    admin_refused: u32,
    admin_connections: usize,
    repo_listen: Option<String>,
    signing_key: Option<PathBuf>,
    settings_numbers: [i64; 5],
    reconcile_interval: u64,
    database_connections: usize,
    main_records_kept: i64,
    publish_url: Option<String>,
    publish_region: String,
    publish_interval: u64,
    site_dir: Option<PathBuf>,
    health_interval: u64,
    otlp_url: Option<String>,
    ca_file: Option<PathBuf>,
    alert_urls: Vec<String>,
    /// after, clear after, remind, alive
    alert_numbers: [i64; 4],
    site_url: Option<String>,
    api_url: Option<String>,
    machine_history: u64,
    stored_stages: Vec<repo::Stage>,
    superseded_kept: i64,
    docs_publish_url: Option<String>,
    docs_url: Option<String>,
}

fn parse_options(args: &[String]) -> Result<Options, String> {
    let mut data_dir = None;
    let mut worker_listen = "0.0.0.0:8443".to_string();
    let mut admin_listen = "127.0.0.1:8444".to_string();
    let mut tls_cert = None;
    let mut tls_key = None;
    let mut admin_tls_cert = None;
    let mut admin_tls_key = None;
    let mut admin_refused = 10;
    let mut admin_connections = 8;
    let mut repo_listen = None;
    let mut signing_key = None;
    let mut reconcile_interval = 5;
    let mut database_connections = 8;
    let mut main_records_kept = 3;
    let mut publish_url = None;
    let mut publish_region = "us-east-1".to_string();
    let mut publish_interval = 10;
    let mut site_dir = None;
    let mut health_interval = 60;
    let mut otlp_url = None;
    let mut ca_file = None;
    let mut alert_urls = Vec::new();
    let mut alert_numbers = [60i64, 60, 86400, 0];
    let mut site_url = None;
    let mut api_url = None;
    let mut machine_history = 300;
    let mut stored_stages = Vec::new();
    let mut docs_publish_url = None;
    let mut docs_url = None;
    let mut superseded_kept = 3600;
    // lease, report interval, claim interval, max failures, backoff
    let mut numbers = [60i64, 10, 3, 3, 30];
    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        let mut value = || {
            iter.next()
                .cloned()
                .ok_or_else(|| format!("{arg} needs a value"))
        };
        let number = |text: String| {
            text.parse::<i64>()
                .ok()
                .filter(|n| *n > 0)
                .ok_or_else(|| format!("{arg} needs a positive whole number"))
        };
        let or_zero = |text: String| {
            text.parse::<i64>()
                .ok()
                .filter(|n| *n >= 0)
                .ok_or_else(|| format!("{arg} needs a whole number that is not negative"))
        };
        match arg.as_str() {
            "--alert-url" => alert_urls.push(value()?),
            "--alert-after-seconds" => alert_numbers[0] = or_zero(value()?)?,
            "--alert-clear-after-seconds" => alert_numbers[1] = or_zero(value()?)?,
            "--alert-remind-seconds" => alert_numbers[2] = or_zero(value()?)?,
            "--alert-alive-seconds" => alert_numbers[3] = or_zero(value()?)?,
            "--site-url" => site_url = Some(value()?),
            "--api-url" => api_url = Some(value()?),
            "--machine-history-seconds" => machine_history = number(value()?)? as u64,
            "--data-dir" => data_dir = Some(PathBuf::from(value()?)),
            "--worker-listen" => worker_listen = value()?,
            "--admin-listen" => admin_listen = value()?,
            "--tls-cert" => tls_cert = Some(PathBuf::from(value()?)),
            "--tls-key" => tls_key = Some(PathBuf::from(value()?)),
            "--admin-tls-cert" => admin_tls_cert = Some(PathBuf::from(value()?)),
            "--admin-tls-key" => admin_tls_key = Some(PathBuf::from(value()?)),
            "--admin-refused-per-minute" => admin_refused = number(value()?)?.max(1) as u32,
            "--admin-connections-per-source" => {
                admin_connections = number(value()?)?.max(1) as usize
            }
            "--repo-listen" => repo_listen = Some(value()?),
            "--signing-key" => signing_key = Some(PathBuf::from(value()?)),
            "--reconcile-interval-seconds" => reconcile_interval = number(value()?)? as u64,
            "--database-connections" => database_connections = number(value()?)? as usize,
            "--main-records-kept" => main_records_kept = number(value()?)?,
            "--publish-url" => publish_url = Some(value()?),
            "--publish-region" => publish_region = value()?,
            "--docs-publish-url" => docs_publish_url = Some(value()?),
            "--docs-url" => docs_url = Some(value()?),
            "--publish-stages" => {
                for name in value()?.split(',') {
                    let stage = repo::Stage::parse(name).ok_or_else(|| {
                        format!("--publish-stages: {name:?} is not building, testing or main")
                    })?;
                    if !stored_stages.contains(&stage) {
                        stored_stages.push(stage);
                    }
                }
            }
            "--superseded-kept-seconds" => superseded_kept = or_zero(value()?)?,
            "--publish-interval-seconds" => publish_interval = number(value()?)? as u64,
            "--site-dir" => site_dir = Some(PathBuf::from(value()?)),
            "--health-interval-seconds" => health_interval = number(value()?)? as u64,
            "--otlp-url" => otlp_url = Some(value()?),
            "--ca-file" => ca_file = Some(PathBuf::from(value()?)),
            "--lease-seconds" => numbers[0] = number(value()?)?,
            "--report-interval-seconds" => numbers[1] = number(value()?)?,
            "--claim-interval-seconds" => numbers[2] = number(value()?)?,
            "--max-infrastructure-failures" => numbers[3] = number(value()?)?,
            "--retry-backoff-seconds" => numbers[4] = number(value()?)?,
            other => return Err(format!("unknown argument {other:?}")),
        }
    }
    if admin_tls_cert.is_some() != admin_tls_key.is_some() {
        return Err("--admin-tls-cert and --admin-tls-key must be given together".to_string());
    }
    if tls_cert.is_some() != tls_key.is_some() {
        return Err("--tls-cert and --tls-key must be given together".to_string());
    }
    if site_dir.is_some() && publish_url.is_none() {
        return Err("--site-dir needs --publish-url".to_string());
    }
    if docs_publish_url.is_some() && publish_url.is_none() {
        return Err("--docs-publish-url needs --publish-url".to_string());
    }
    if docs_publish_url.is_some() != docs_url.is_some() {
        return Err("--docs-publish-url and --docs-url must be given together".to_string());
    }
    if !stored_stages.is_empty() && (publish_url.is_none() || signing_key.is_none()) {
        return Err("--publish-stages needs --publish-url and --signing-key".to_string());
    }
    if numbers[1] * 2 > numbers[0] {
        return Err("--lease-seconds must be at least twice --report-interval-seconds".to_string());
    }
    Ok(Options {
        data_dir: data_dir.ok_or("--data-dir is required")?,
        worker_listen,
        admin_listen,
        tls_cert,
        tls_key,
        admin_tls_cert,
        admin_tls_key,
        admin_refused,
        admin_connections,
        repo_listen,
        signing_key,
        reconcile_interval,
        database_connections,
        main_records_kept,
        publish_url,
        publish_region,
        publish_interval,
        site_dir,
        health_interval,
        otlp_url,
        ca_file,
        alert_urls,
        alert_numbers,
        site_url,
        api_url,
        machine_history,
        stored_stages,
        superseded_kept,
        docs_publish_url,
        docs_url,
        settings_numbers: numbers,
    })
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.iter().any(|a| a == "--help" || a == "-h") {
        print!("{USAGE}");
        return ExitCode::SUCCESS;
    }
    match run(&args) {
        Ok(()) => ExitCode::SUCCESS,
        Err(message) => {
            eprintln!("ci-coordinator: {message}");
            ExitCode::FAILURE
        }
    }
}

fn run(args: &[String]) -> Result<(), String> {
    let options = parse_options(args)?;
    let database_url = std::env::var("CI_DATABASE_URL")
        .map_err(|_| "the CI_DATABASE_URL environment variable is not set".to_string())?;
    let database = ci_postgres::Config::parse(&database_url).map_err(|e| e.to_string())?;
    std::fs::create_dir_all(&options.data_dir)
        .map_err(|e| format!("cannot create {}: {e}", options.data_dir.display()))?;

    let acceptor = match (&options.tls_cert, &options.tls_key) {
        (Some(cert), Some(key)) => {
            Some(Acceptor::from_pem_files(cert, key).map_err(|e| e.to_string())?)
        }
        _ => None,
    };

    let admin_acceptor = match (&options.admin_tls_cert, &options.admin_tls_key) {
        (Some(cert), Some(key)) => {
            Some(Acceptor::from_pem_files(cert, key).map_err(|e| e.to_string())?)
        }
        _ => None,
    };

    let signing_key = match &options.signing_key {
        Some(path) => {
            let text = std::fs::read_to_string(path)
                .map_err(|e| format!("cannot read {}: {e}", path.display()))?;
            let key = ci_openpgp::SigningKey::from_file_text(&text)
                .map_err(|e| format!("{}: {e}", path.display()))?;
            eprintln!(
                "repository indexes are signed by {} ({})",
                key.fingerprint_hex(),
                key.user_id()
            );
            Some(key)
        }
        None => None,
    };

    let forges = ci_net::Connector::with_public_roots(options.ca_file.as_deref())
        .map_err(|e| e.to_string())?;
    let publisher = match &options.publish_url {
        Some(url) => {
            let variable = |name: &str| {
                std::env::var(name)
                    .map_err(|_| format!("--publish-url needs the {name} environment variable"))
            };
            let client = ci_s3::Client::new(
                forges.clone(),
                url,
                &options.publish_region,
                ci_s3::Credentials {
                    access_key: variable("CI_PUBLISH_ACCESS_KEY")?,
                    secret_key: variable("CI_PUBLISH_SECRET_KEY")?,
                },
            )
            .map_err(|e| format!("--publish-url: {e}"))?;
            Some(api::publish::Publisher::new(
                client,
                Duration::from_secs(options.publish_interval),
                Duration::from_secs(options.machine_history),
            ))
        }
        None => None,
    };

    let otlp = match &options.otlp_url {
        Some(url) => Some(
            api::health::Otlp::new(
                forges.clone(),
                url,
                std::env::var("CI_OTLP_AUTHORIZATION").ok(),
            )
            .map_err(|e| format!("--otlp-url: {e}"))?,
        ),
        None => None,
    };

    let [alert_after, alert_clear_after, alert_remind, alert_alive] = options.alert_numbers;
    let alerts = api::alerts::Alerts::new(
        &forges,
        &options.alert_urls,
        alert_after,
        alert_clear_after,
        alert_remind,
        alert_alive,
        options.site_url.clone(),
        std::env::var("CI_ALERT_AUTHORIZATION").ok(),
        std::env::var("CI_ALERT_SECRET").ok(),
    )
    .map_err(|e| format!("--alert-url: {e}"))?;

    let site_origin =
        match &options.site_url {
            Some(url) => Some(api::control::origin_of(url).ok_or_else(|| {
                format!("--site-url: {url:?} is not an http:// or https:// address")
            })?),
            None => None,
        };
    let api_url = match &options.api_url {
        Some(url) => {
            ci_net::Url::parse(url).map_err(|e| format!("--api-url: {e}"))?;
            if options.site_url.is_none() {
                return Err(
                    "--api-url needs --site-url: only pages of the site may call \
                            the admin API from a browser"
                        .to_string(),
                );
            }
            Some(url.trim_end_matches('/').to_string())
        }
        None => None,
    };
    // The documentation of packages is pages and scripts made from the
    // packages' sources. It may not be where the site is: there it could
    // read the token a visitor gave the site.
    let docs_url = match &options.docs_url {
        Some(url) => {
            let origin = api::control::origin_of(url).ok_or_else(|| {
                format!("--docs-url: {url:?} is not an http:// or https:// address")
            })?;
            if site_origin.as_deref() == Some(origin.as_str()) {
                return Err(
                    "--docs-url must be at another address than --site-url: a page of \
                     documentation is made from a package's source, and a page at the \
                     site's address can read the token a visitor gave the site"
                        .to_string(),
                );
            }
            Some(url.trim_end_matches('/').to_string())
        }
        None => None,
    };
    let docs_store = match &options.docs_publish_url {
        Some(url) => {
            if options.publish_url.as_deref().is_some_and(|site| {
                let (site, docs) = (site.trim_end_matches('/'), url.trim_end_matches('/'));
                docs == site || docs.starts_with(&format!("{site}/"))
            }) {
                return Err("--docs-publish-url must not be inside --publish-url".to_string());
            }
            let variable = |name: &str| {
                std::env::var(name).map_err(|_| {
                    format!("--docs-publish-url needs the {name} environment variable")
                })
            };
            Some(
                ci_s3::Client::new(
                    forges.clone(),
                    url,
                    &options.publish_region,
                    ci_s3::Credentials {
                        access_key: variable("CI_PUBLISH_ACCESS_KEY")?,
                        secret_key: variable("CI_PUBLISH_SECRET_KEY")?,
                    },
                )
                .map_err(|e| format!("--docs-publish-url: {e}"))?,
            )
        }
        None => None,
    };
    let [lease, report, claim, max_failures, backoff] = options.settings_numbers;
    let coordinator = Arc::new(Coordinator {
        alerts,
        health: api::health::Health::new(
            options.data_dir.clone(),
            Duration::from_secs(options.health_interval),
            otlp,
        ),
        publisher,
        docs_store,
        signing_key,
        publishing: std::sync::Mutex::new(()),
        reconciling: std::sync::Mutex::new(()),
        reconcile_millis: std::sync::atomic::AtomicU64::new(0),
        forges,
        db: db::Db::open(database, options.database_connections)?,
        settings: Settings {
            data_dir: options.data_dir.clone(),
            lease_seconds: lease,
            report_interval_seconds: report,
            claim_interval_seconds: claim,
            max_infrastructure_failures: max_failures,
            retry_backoff_seconds: backoff,
            max_artifact_bytes: 16 * 1024 * 1024 * 1024,
            main_records_kept: options.main_records_kept,
            site_origin,
            api_url,
            docs_url,
            stored_stages: options.stored_stages.clone(),
            superseded_kept_seconds: options.superseded_kept,
        },
    });

    // With no admin token, nobody could use the admin API to create one.
    // The first is written to a file that only this user can read.
    if let Some(token) = coordinator
        .bootstrap_admin_token()
        .map_err(|e| e.to_string())?
    {
        let path = options.data_dir.join("admin-token");
        write_private_file(&path, &token)
            .map_err(|e| format!("cannot write {}: {e}", path.display()))?;
        eprintln!(
            "created the first admin token and wrote it to {}",
            path.display()
        );
    }

    if let (Some(url), false) = (&options.publish_url, options.stored_stages.is_empty()) {
        // Somewhere new holds no repository yet, so every stage is
        // stored again from the start.
        if coordinator
            .db
            .repositories_stored_in(url)
            .map_err(|e| e.to_string())?
        {
            eprintln!("the repositories go to another store than before: storing every stage");
        }
    }
    if let Some(url) = &options.docs_publish_url {
        if coordinator
            .db
            .docs_stored_in(url)
            .map_err(|e| e.to_string())?
        {
            eprintln!("the documentation goes to another store than before: storing all of it");
        }
    }
    // A stop between publishing a build and writing the index left the
    // index behind what the repository holds.
    coordinator.write_stale_indexes()?;

    if let Some(url) = &options.publish_url {
        // Somewhere new holds nothing yet, so every job is published again.
        if coordinator
            .db
            .publish_destination(url)
            .map_err(|e| e.to_string())?
        {
            eprintln!("publishing to {url}, which is new: every job will be published");
        } else {
            eprintln!("publishing to {url}");
        }
        if let Some(directory) = &options.site_dir {
            let files = coordinator.publish_site(directory)?;
            eprintln!(
                "stored the {files} files of the site from {}",
                directory.display()
            );
        }
    }

    // Time spent down must not count against workers that could not
    // reach the coordinator.
    let extended = coordinator
        .db
        .extend_all_leases(lease)
        .map_err(|e| e.to_string())?;
    if extended > 0 {
        eprintln!("extended the lease of {extended} running job(s)");
    }

    let worker_listener = TcpListener::bind(&options.worker_listen)
        .map_err(|e| format!("cannot listen on {}: {e}", options.worker_listen))?;
    let admin_listener = TcpListener::bind(&options.admin_listen)
        .map_err(|e| format!("cannot listen on {}: {e}", options.admin_listen))?;
    let transport = |tls: bool| {
        if tls {
            "TLS"
        } else {
            "plain HTTP, for local use only"
        }
    };
    let admin_address = admin_listener.local_addr().map_err(|e| e.to_string())?;
    eprintln!(
        "worker API on {} ({}), admin API on {} ({})",
        worker_listener.local_addr().map_err(|e| e.to_string())?,
        transport(acceptor.is_some()),
        admin_address,
        transport(admin_acceptor.is_some()),
    );
    if admin_acceptor.is_none() && !admin_address.ip().is_loopback() {
        eprintln!(
            "warning: the admin API is reachable from other machines over plain HTTP: \
             its tokens can be read on the way; give --admin-tls-cert and --admin-tls-key"
        );
    }

    {
        // The admin API may face the internet, so each address is held
        // to a few connections and a few refused calls.
        let sources = Arc::new(ci_http::server::Sources::new(ci_http::server::Limits {
            connections: options.admin_connections,
            refused: options.admin_refused,
            window: Duration::from_secs(60),
            head: Duration::from_secs(10),
        }));
        {
            let sources = Arc::clone(&sources);
            thread::spawn(move || loop {
                thread::sleep(Duration::from_secs(60));
                let turned_away = sources.take_turned_away();
                if turned_away > 0 {
                    eprintln!(
                        "admin API: closed {turned_away} connection(s) unanswered in the last \
                         minute, from addresses over their limits"
                    );
                }
            });
        }
        let coordinator = Arc::clone(&coordinator);
        thread::spawn(move || {
            ci_http::server::serve_limited(
                admin_listener,
                16,
                sources,
                move |socket| match &admin_acceptor {
                    Some(acceptor) => acceptor.accept(socket),
                    None => Ok(Stream::Plain(socket)),
                },
                move |request| coordinator.handle_admin(request),
            )
        });
    }
    {
        // The reconciler does nothing until it is given settings.
        let coordinator = Arc::clone(&coordinator);
        let interval = Duration::from_secs(options.reconcile_interval);
        thread::spawn(move || {
            let mut last_error = String::new();
            loop {
                thread::sleep(interval);
                let started = std::time::Instant::now();
                // CI's runs are followed at the same pace.
                if let Err(message) = coordinator.ci_step() {
                    eprintln!("ci: {message}");
                }
                let result = coordinator.reconcile();
                coordinator.reconcile_millis.store(
                    started.elapsed().as_millis() as u64,
                    std::sync::atomic::Ordering::Relaxed,
                );
                match result {
                    Ok(()) => last_error.clear(),
                    // The same trouble every five seconds is said once.
                    Err(message) if message != last_error => {
                        eprintln!("reconciler: {message}");
                        last_error = message;
                    }
                    Err(_) => {}
                }
            }
        });
    }
    {
        let coordinator = Arc::clone(&coordinator);
        let interval = coordinator.health.interval;
        if let Some(url) = &options.otlp_url {
            eprintln!("exporting metrics to {url} as OTLP");
        }
        thread::spawn(move || {
            let mut last_error = String::new();
            loop {
                let started = std::time::Instant::now();
                match coordinator.health_step() {
                    Ok(()) => last_error.clear(),
                    // The same trouble at every step is said once.
                    Err(message) if message != last_error => {
                        eprintln!("health: {message}");
                        last_error = message;
                    }
                    Err(_) => {}
                }
                thread::sleep(interval.saturating_sub(started.elapsed()));
            }
        });
    }
    {
        // The problems are kept whether or not anyone is told of them.
        let coordinator = Arc::clone(&coordinator);
        let interval = coordinator.alerts.step_interval();
        for webhook in &coordinator.alerts.webhooks {
            eprintln!("alerts go to the webhook at {}", webhook.host);
        }
        thread::spawn(move || {
            let mut last_error = String::new();
            loop {
                let started = std::time::Instant::now();
                match coordinator.alert_step() {
                    Ok(()) => last_error.clear(),
                    // The same trouble at every step is said once.
                    Err(message) if message != last_error => {
                        eprintln!("alerts: {message}");
                        last_error = message;
                    }
                    Err(_) => {}
                }
                thread::sleep(interval.saturating_sub(started.elapsed()));
            }
        });
    }
    if coordinator.publisher.is_some() {
        let coordinator = Arc::clone(&coordinator);
        let interval = Duration::from_secs(options.publish_interval);
        thread::spawn(move || {
            let mut last_error = String::new();
            loop {
                let started = std::time::Instant::now();
                let result = coordinator
                    .publish_step()
                    .and_then(|done| coordinator.store_what_is_behind().map(|()| done))
                    .and_then(|done| coordinator.store_docs().map(|_| done));
                match &result {
                    Ok(_) => coordinator.health.published_at.store(
                        std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .map_or(0, |d| d.as_secs() as i64),
                        std::sync::atomic::Ordering::Relaxed,
                    ),
                    Err(message) => {
                        *coordinator
                            .health
                            .publish_error
                            .lock()
                            .unwrap_or_else(|e| e.into_inner()) = message.clone();
                    }
                }
                match result {
                    Ok(done) => {
                        if !last_error.is_empty() {
                            eprintln!("publisher: publishing again");
                            last_error.clear();
                        }
                        // Only a step that did a lot is worth a line.
                        let took = started.elapsed();
                        if done.jobs >= 100 || took >= interval {
                            eprintln!(
                                "publisher: {} jobs, {} objects, {} bytes in {} ms; {} jobs wait",
                                done.jobs,
                                done.objects,
                                done.bytes,
                                took.as_millis(),
                                done.waiting
                            );
                        }
                    }
                    // The same trouble at every step is said once.
                    Err(message) if message != last_error => {
                        eprintln!("publisher: {message}");
                        last_error = message;
                    }
                    Err(_) => {}
                }
                thread::sleep(interval.saturating_sub(started.elapsed()));
            }
        });
    }
    if let Some(address) = &options.repo_listen {
        let listener =
            TcpListener::bind(address).map_err(|e| format!("cannot listen on {address}: {e}"))?;
        eprintln!(
            "package repositories on {} (plain HTTP, read-only)",
            listener.local_addr().map_err(|e| e.to_string())?
        );
        let coordinator = Arc::clone(&coordinator);
        thread::spawn(move || {
            ci_http::server::serve(
                listener,
                16,
                |socket| Ok(Stream::Plain(socket)),
                move |request| coordinator.handle_repository(request),
            )
        });
    }
    {
        let coordinator = Arc::clone(&coordinator);
        thread::spawn(move || loop {
            thread::sleep(Duration::from_secs(2));
            match coordinator.db.expire_leases(max_failures, backoff) {
                Ok(expired) => {
                    for (job_id, result) in expired {
                        eprintln!("job {job_id}: the worker stopped reporting; {result:?}");
                    }
                }
                Err(e) => eprintln!("error: checking leases: {e}"),
            }
        });
    }

    let error = ci_http::server::serve(
        worker_listener,
        16,
        move |socket| match &acceptor {
            Some(acceptor) => acceptor.accept(socket),
            None => Ok(Stream::Plain(socket)),
        },
        move |request| coordinator.handle_worker(request),
    );
    Err(format!("the worker API stopped: {error}"))
}

/// Writes a file that only the current user can read. On Unix the
/// permissions are set when the file is created, so there is no moment at
/// which others could read it. On Windows the file takes the permissions
/// of its directory, so the data directory itself must be private.
fn write_private_file(path: &std::path::Path, contents: &str) -> std::io::Result<()> {
    use std::io::Write;
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    // A leftover file from an earlier database is replaced, never
    // appended to or reused.
    let _ = std::fs::remove_file(path);
    let mut file = options.open(path)?;
    file.write_all(contents.as_bytes())?;
    file.write_all(b"\n")?;
    file.sync_all()
}
