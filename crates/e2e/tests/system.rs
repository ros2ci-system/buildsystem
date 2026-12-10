// Copyright 2026 The ros2ci authors
// SPDX-License-Identifier: Apache-2.0

//! The whole system together: the coordinator, real workers, the admin
//! tool, a PostgreSQL server and real containers.
//!
//! These tests need both `CI_POSTGRES_URL` and `CI_CONTAINER_RUNTIME`, and
//! are skipped without them. They run the three programs from the build
//! directory, and `cargo test` does not build all of them, so build the
//! workspace first: `cargo build --workspace`.

use std::fs;
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use ci_http::server::{serve, Request, Response};
use ci_json::Value;

static NEXT: AtomicU32 = AtomicU32::new(0);

/// What differs between Linux and Windows containers.
struct Platform {
    image: &'static str,
    shell: [&'static str; 2],
    /// Prints its input file, writes two outputs, and succeeds.
    work: &'static str,
    /// Prints a line, then waits ten minutes.
    wait: &'static str,
    /// Prints lines for about six seconds, writes an output, succeeds.
    slow: &'static str,
    /// Prints a line, then fails with exit code 3.
    fail: &'static str,
}

#[cfg(not(windows))]
const PLATFORM: Platform = Platform {
    image: "docker.io/library/alpine:3.20",
    shell: ["sh", "-c"],
    work: "echo working; cat /job/in/input.txt; echo done > /job/out/result.txt; \
           mkdir /job/out/sub; cp /job/in/input.txt /job/out/sub/copy.txt",
    wait: "echo waiting; sleep 600",
    slow: "for i in 1 2 3 4 5 6; do echo step $i; sleep 1; done; echo done > /job/out/result.txt",
    fail: "echo about to fail; exit 3",
};

#[cfg(windows)]
const PLATFORM: Platform = Platform {
    image: "mcr.microsoft.com/windows/nanoserver:ltsc2025",
    shell: ["cmd", "/c"],
    work: "echo working& type C:\\job\\in\\input.txt& echo done> C:\\job\\out\\result.txt& \
           mkdir C:\\job\\out\\sub& copy C:\\job\\in\\input.txt C:\\job\\out\\sub\\copy.txt >NUL",
    wait: "echo waiting& ping -n 600 127.0.0.1 >NUL",
    slow: "(for /L %i in (1,1,6) do @(echo step %i& ping -n 2 127.0.0.1 >NUL))& echo done> C:\\job\\out\\result.txt",
    fail: "echo about to fail& exit 3",
};

struct Services {
    postgres: String,
    runtime: String,
}

fn services() -> Option<Services> {
    let get = |name: &str| std::env::var(name).ok().filter(|v| !v.is_empty());
    match (get("CI_POSTGRES_URL"), get("CI_CONTAINER_RUNTIME")) {
        (Some(postgres), Some(runtime)) => Some(Services { postgres, runtime }),
        _ => {
            eprintln!("skipped: CI_POSTGRES_URL and CI_CONTAINER_RUNTIME are not both set");
            None
        }
    }
}

/// The path of one of the workspace's programs, next to this test.
fn program(name: &str) -> PathBuf {
    // Cargo has kept test binaries in different places below the profile
    // directory over time, so look upwards for the program.
    let file = format!("{name}{}", std::env::consts::EXE_SUFFIX);
    let test = std::env::current_exe().unwrap();
    test.ancestors()
        .skip(1)
        .take(6)
        .map(|dir| dir.join(&file))
        .find(|path| path.is_file())
        .unwrap_or_else(|| {
            panic!(
                "{file} is not above {}; run `cargo build --workspace` first",
                test.display()
            )
        })
}

fn fixture(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../net/tests/fixtures")
        .join(name)
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// Kills a child process when dropped.
struct Process(Child);

impl Process {
    /// Waits for the process to end by itself and returns its exit code.
    fn wait_for_exit(&mut self, limit: Duration) -> Option<i32> {
        let deadline = Instant::now() + limit;
        loop {
            if let Some(status) = self.0.try_wait().unwrap() {
                return status.code();
            }
            assert!(Instant::now() < deadline, "the process did not exit");
            thread::sleep(Duration::from_millis(200));
        }
    }

    fn kill(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        self.kill();
    }
}

struct System {
    services: Services,
    dir: PathBuf,
    database: String,
    database_url: String,
    worker_port: u16,
    admin_port: u16,
    tls: bool,
    coordinator: Process,
    workers: Vec<Process>,
}

impl System {
    fn start(tls: bool, coordinator_options: &[&str]) -> Option<System> {
        let services = services()?;
        let database = format!(
            "ros2ci_e2e_{}_{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::SeqCst)
        );
        let mut admin = ci_postgres::Connection::connect(
            &ci_postgres::Config::parse(&services.postgres).unwrap(),
        )
        .unwrap();
        admin
            .batch(&format!("DROP DATABASE IF EXISTS {database}"))
            .unwrap();
        admin.batch(&format!("CREATE DATABASE {database}")).unwrap();
        let database_url = format!(
            "{}/{database}",
            services.postgres.rsplit_once('/').unwrap().0
        );
        let dir = std::env::temp_dir().join(&database);
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        let mut system = System {
            services,
            dir,
            database,
            database_url,
            worker_port: free_port(),
            admin_port: free_port(),
            tls,
            coordinator: Process(
                Command::new(program("ci-admin"))
                    .arg("--help")
                    .stdout(Stdio::null())
                    .spawn()
                    .unwrap(),
            ),
            workers: Vec::new(),
        };
        system.coordinator = system.spawn_coordinator(coordinator_options);
        Some(system)
    }

    fn spawn_coordinator(&self, options: &[&str]) -> Process {
        let mut command = Command::new(program("ci-coordinator"));
        command
            .env("CI_DATABASE_URL", &self.database_url)
            .arg("--data-dir")
            .arg(self.dir.join("data"))
            .arg("--worker-listen")
            .arg(format!("127.0.0.1:{}", self.worker_port))
            .arg("--admin-listen")
            .arg(format!("127.0.0.1:{}", self.admin_port))
            .args([
                "--report-interval-seconds",
                "1",
                "--claim-interval-seconds",
                "1",
            ])
            .args(options)
            .stderr(fs::File::create(self.dir.join("coordinator.log")).unwrap());
        if self.tls {
            command
                .arg("--tls-cert")
                .arg(fixture("server.pem"))
                .arg("--tls-key")
                .arg(fixture("server.key"));
        }
        let process = Process(command.spawn().unwrap());
        let deadline = Instant::now() + Duration::from_secs(20);
        while TcpStream::connect(("127.0.0.1", self.worker_port)).is_err()
            || TcpStream::connect(("127.0.0.1", self.admin_port)).is_err()
        {
            assert!(Instant::now() < deadline, "the coordinator did not start");
            thread::sleep(Duration::from_millis(50));
        }
        process
    }

    fn admin(&self, args: &[&str]) -> Output {
        Command::new(program("ci-admin"))
            .arg("--admin-url")
            .arg(format!("http://127.0.0.1:{}", self.admin_port))
            .arg("--token-file")
            .arg(self.dir.join("data/admin-token"))
            .args(args)
            .output()
            .unwrap()
    }

    fn admin_ok(&self, args: &[&str]) -> String {
        let output = self.admin(args);
        assert!(
            output.status.success(),
            "ci-admin {args:?} failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap()
    }

    /// Starts a worker in a pool and returns its index.
    fn start_worker(&mut self, pool: &str) -> usize {
        let index = self.workers.len();
        let process = self.spawn_worker(pool, index);
        self.workers.push(process);
        index
    }

    /// Starts the worker with this index again, in the same work
    /// directory, as when a crashed worker is restarted.
    fn restart_worker(&mut self, pool: &str, index: usize) {
        self.workers[index].kill();
        self.workers[index] = self.spawn_worker(pool, index);
    }

    fn spawn_worker(&self, pool: &str, index: usize) -> Process {
        let token = self.admin_ok(&[
            "create-worker-token",
            "--name",
            "test worker",
            "--pool",
            pool,
        ]);
        let token_file = self.dir.join(format!("token-{index}"));
        fs::write(&token_file, token).unwrap();
        let scheme = if self.tls { "https" } else { "http" };
        let mut command = Command::new(program("ci-worker"));
        command
            .arg("work")
            .arg("--coordinator")
            .arg(format!("{scheme}://localhost:{}", self.worker_port))
            .arg("--token-file")
            .arg(&token_file)
            .arg("--work-dir")
            .arg(self.dir.join(format!("worker-{index}")))
            .arg("--runtime")
            .arg(&self.services.runtime)
            .stderr(
                fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(self.dir.join(format!("worker-{index}.log")))
                    .unwrap(),
            );
        if self.tls {
            command.arg("--ca-file").arg(fixture("ca.pem"));
        }
        Process(command.spawn().unwrap())
    }

    /// Queues a job that runs `script`, and returns its id.
    fn submit(&self, pool: &str, script: &str, timeout: i64, inputs: &[(&str, String)]) -> String {
        let description = Value::object([
            ("image", Value::from(PLATFORM.image)),
            (
                "command",
                Value::strings([PLATFORM.shell[0], PLATFORM.shell[1], script]),
            ),
            (
                "inputs",
                Value::Array(
                    inputs
                        .iter()
                        .map(|(name, url)| {
                            Value::object([
                                ("name", Value::from(*name)),
                                ("url", Value::from(url.as_str())),
                            ])
                        })
                        .collect(),
                ),
            ),
            ("timeout_seconds", Value::Int(timeout)),
        ]);
        let file = self
            .dir
            .join(format!("job-{}.json", NEXT.fetch_add(1, Ordering::SeqCst)));
        fs::write(&file, description.to_json_pretty()).unwrap();
        let (os, arch) = self.platform();
        self.admin_ok(&[
            "submit",
            "--pool",
            pool,
            "--os",
            &os,
            "--arch",
            &arch,
            "--job",
            file.to_str().unwrap(),
        ])
        .trim()
        .to_string()
    }

    /// Queues a job from a complete description, and returns its id.
    fn submit_description(&self, pool: &str, description: &Value) -> String {
        let file = self
            .dir
            .join(format!("job-{}.json", NEXT.fetch_add(1, Ordering::SeqCst)));
        fs::write(&file, description.to_json_pretty()).unwrap();
        let (os, arch) = self.platform();
        self.admin_ok(&[
            "submit",
            "--pool",
            pool,
            "--os",
            &os,
            "--arch",
            &arch,
            "--job",
            file.to_str().unwrap(),
        ])
        .trim()
        .to_string()
    }

    /// The operating system and architecture the workers register with,
    /// read back from the coordinator's log.
    fn platform(&self) -> (String, String) {
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            let log = fs::read_to_string(self.dir.join("coordinator.log")).unwrap_or_default();
            if let Some(line) = log.lines().find(|l| l.contains("registered: pool")) {
                let platform = line.rsplit(' ').next().unwrap();
                let (os, arch) = platform.split_once('/').unwrap();
                return (os.to_string(), arch.to_string());
            }
            assert!(Instant::now() < deadline, "no worker registered:\n{log}");
            thread::sleep(Duration::from_millis(100));
        }
    }

    fn status(&self, job: &str) -> Value {
        ci_json::parse(&self.admin_ok(&["status", job])).unwrap()
    }

    fn wait_for(&self, job: &str, what: &str, done: impl Fn(&Value) -> bool) -> Value {
        let deadline = Instant::now() + Duration::from_secs(180);
        loop {
            let status = self.status(job);
            if done(&status) {
                return status;
            }
            assert!(
                Instant::now() < deadline,
                "job {job} never reached: {what}\nstatus: {}\ncoordinator log:\n{}\nworker logs:\n{}",
                status.to_json_pretty(),
                fs::read_to_string(self.dir.join("coordinator.log")).unwrap_or_default(),
                (0..self.workers.len())
                    .map(|i| fs::read_to_string(self.dir.join(format!("worker-{i}.log"))).unwrap_or_default())
                    .collect::<Vec<_>>()
                    .join("\n---\n"),
            );
            thread::sleep(Duration::from_millis(250));
        }
    }

    fn wait_finished(&self, job: &str) -> Value {
        self.wait_for(job, "finished", |s| str_of(s, "state") == "finished")
    }

    fn wait_for_log(&self, job: &str, text: &str) {
        let deadline = Instant::now() + Duration::from_secs(180);
        while !self.admin_ok(&["log", job]).contains(text) {
            assert!(
                Instant::now() < deadline,
                "job {job}'s log never showed {text:?}"
            );
            thread::sleep(Duration::from_millis(250));
        }
    }

    fn artifact(&self, job: &str, name: &str) -> Vec<u8> {
        let file = self
            .dir
            .join(format!("fetched-{}", NEXT.fetch_add(1, Ordering::SeqCst)));
        self.admin_ok(&["artifact", job, name, "--output", file.to_str().unwrap()]);
        fs::read(file).unwrap()
    }
}

impl Drop for System {
    fn drop(&mut self) {
        for worker in &mut self.workers {
            worker.kill();
        }
        self.coordinator.kill();
        if thread::panicking() {
            // Leave the logs where a person can read them.
            eprintln!("logs kept in {}", self.dir.display());
        } else {
            let _ = fs::remove_dir_all(&self.dir);
        }
        if let Ok(mut admin) = ci_postgres::Connection::connect(
            &ci_postgres::Config::parse(&self.services.postgres).unwrap(),
        ) {
            let _ = admin.batch(&format!(
                "DROP DATABASE IF EXISTS {} WITH (FORCE)",
                self.database
            ));
        }
    }
}

fn str_of<'a>(value: &'a Value, key: &str) -> &'a str {
    value.get(key).and_then(Value::as_str).unwrap_or("")
}

fn artifact_names(status: &Value) -> Vec<&str> {
    status
        .get("artifacts")
        .and_then(Value::as_array)
        .unwrap()
        .iter()
        .map(|a| str_of(a, "path"))
        .collect()
}

/// Serves one fixed body at every path, and returns the server's URL.
fn serve_input(body: &'static [u8]) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    thread::spawn(move || {
        serve(listener, 2, Ok, move |request: &mut Request<'_>| {
            if request.path == "/missing" {
                Response::empty(404)
            } else {
                Response::new(200, "application/octet-stream", body)
            }
        })
    });
    format!("http://127.0.0.1:{port}")
}

fn assert_no_job_directories(system: &System, worker: usize) {
    let dir = system.dir.join(format!("worker-{worker}"));
    let left: Vec<_> = fs::read_dir(&dir)
        .map(|d| {
            d.flatten()
                .filter(|e| e.file_name() != "worker-id")
                .collect()
        })
        .unwrap_or_default();
    assert!(
        left.is_empty(),
        "the worker left job directories behind in {}",
        dir.display()
    );
}

fn has(path: &Path) -> bool {
    path.exists()
}

#[test]
fn a_job_runs_end_to_end_over_tls() {
    let Some(mut system) = System::start(true, &[]) else {
        return;
    };
    let worker = system.start_worker("release");
    let input = serve_input(b"contents of the input\n");

    let job = system.submit(
        "release",
        PLATFORM.work,
        120,
        &[("input.txt", format!("{input}/file"))],
    );
    let done = system.wait_finished(&job);
    assert_eq!(
        str_of(&done, "outcome"),
        "success",
        "{}",
        done.to_json_pretty()
    );
    assert_eq!(done.get("exit_code").unwrap().as_i64(), Some(0));
    assert_eq!(done.get("attempt").unwrap().as_i64(), Some(1));
    assert!(str_of(&done, "image_id").starts_with("sha256:"));

    let log = system.admin_ok(&["log", &job]);
    assert!(log.contains("working"), "{log}");
    assert!(log.contains("contents of the input"), "{log}");

    let mut names = artifact_names(&done);
    names.sort();
    assert_eq!(names, ["result.txt", "sub/copy.txt"]);
    assert_eq!(
        String::from_utf8(system.artifact(&job, "result.txt"))
            .unwrap()
            .trim(),
        "done"
    );
    assert_eq!(
        system.artifact(&job, "sub/copy.txt"),
        b"contents of the input\n"
    );

    assert_no_job_directories(&system, worker);
    assert!(has(&system
        .dir
        .join("data/jobs")
        .join(&job)
        .join("1/log.txt")));
}

#[test]
fn submit_and_wait_follows_the_log_and_reports_failure() {
    let Some(mut system) = System::start(false, &[]) else {
        return;
    };
    system.start_worker("release");
    let (os, arch) = system.platform();
    let write_job = |name: &str, script: &str| {
        let description = Value::object([
            ("image", Value::from(PLATFORM.image)),
            (
                "command",
                Value::strings([PLATFORM.shell[0], PLATFORM.shell[1], script]),
            ),
            ("timeout_seconds", Value::Int(120)),
        ]);
        let file = system.dir.join(name);
        fs::write(&file, description.to_json_pretty()).unwrap();
        file
    };

    let passing = write_job("passing.json", "echo all good");
    let output = system.admin(&[
        "submit",
        "--pool",
        "release",
        "--os",
        &os,
        "--arch",
        &arch,
        "--job",
        passing.to_str().unwrap(),
        "--wait",
    ]);
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(String::from_utf8_lossy(&output.stdout).contains("all good"));
    assert!(String::from_utf8_lossy(&output.stderr).contains("success"));

    let failing = write_job("failing.json", PLATFORM.fail);
    let output = system.admin(&[
        "submit",
        "--pool",
        "release",
        "--os",
        &os,
        "--arch",
        &arch,
        "--job",
        failing.to_str().unwrap(),
        "--wait",
    ]);
    assert_eq!(output.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&output.stdout).contains("about to fail"));
    assert!(String::from_utf8_lossy(&output.stderr).contains("build_failure"));
}

#[test]
fn a_running_job_can_be_cancelled() {
    let Some(mut system) = System::start(false, &[]) else {
        return;
    };
    let worker = system.start_worker("release");
    let job = system.submit("release", PLATFORM.wait, 900, &[]);
    system.wait_for_log(&job, "waiting");

    let started = Instant::now();
    system.admin_ok(&["cancel", &job]);
    let done = system.wait_finished(&job);
    assert_eq!(str_of(&done, "outcome"), "cancelled");
    assert!(
        started.elapsed() < Duration::from_secs(60),
        "the cancel should take effect within a few report intervals"
    );
    assert_no_job_directories(&system, worker);

    // The worker is free again and takes the next job.
    let next = system.submit("release", "echo next", 120, &[]);
    assert_eq!(str_of(&system.wait_finished(&next), "outcome"), "success");
}

#[test]
fn a_job_whose_worker_dies_is_run_again_by_another() {
    let Some(mut system) = System::start(
        false,
        &["--lease-seconds", "4", "--retry-backoff-seconds", "1"],
    ) else {
        return;
    };
    let first = system.start_worker("release");
    let job = system.submit("release", PLATFORM.slow, 300, &[]);
    system.wait_for_log(&job, "step 2");

    // The worker is killed outright, with no chance to say anything.
    system.workers[first].kill();
    let requeued = system.wait_for(&job, "a second attempt", |s| {
        s.get("infrastructure_failures").and_then(Value::as_i64) == Some(1)
    });
    assert_ne!(str_of(&requeued, "state"), "finished");

    system.start_worker("release");
    let done = system.wait_finished(&job);
    assert_eq!(
        str_of(&done, "outcome"),
        "success",
        "{}",
        done.to_json_pretty()
    );
    assert_eq!(done.get("attempt").unwrap().as_i64(), Some(2));
    // The log and artifacts are the second attempt's, complete.
    let log = system.admin_ok(&["log", &job]);
    assert_eq!(log.matches("step 1").count(), 1, "{log}");
    assert!(log.contains("step 6"), "{log}");
    assert_eq!(artifact_names(&done), ["result.txt"]);

    // When the dead worker is started again, it removes the container its
    // first run left behind.
    system.restart_worker("release", first);
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let log =
            fs::read_to_string(system.dir.join(format!("worker-{first}.log"))).unwrap_or_default();
        if log.contains("removed a container left by an earlier run") {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the restarted worker did not clean up:\n{log}"
        );
        thread::sleep(Duration::from_millis(250));
    }
}

#[test]
fn a_coordinator_restart_does_not_disturb_a_running_job() {
    let Some(mut system) = System::start(false, &["--lease-seconds", "4"]) else {
        return;
    };
    system.start_worker("release");
    let job = system.submit("release", PLATFORM.slow, 300, &[]);
    system.wait_for_log(&job, "step 1");

    // Down for longer than the lease, while the job keeps running.
    system.coordinator.kill();
    thread::sleep(Duration::from_secs(6));
    system.coordinator = system.spawn_coordinator(&["--lease-seconds", "4"]);

    let done = system.wait_finished(&job);
    assert_eq!(
        str_of(&done, "outcome"),
        "success",
        "{}",
        done.to_json_pretty()
    );
    assert_eq!(
        done.get("attempt").unwrap().as_i64(),
        Some(1),
        "the job must not have been restarted"
    );
    let log = system.admin_ok(&["log", &job]);
    for step in 1..=6 {
        assert_eq!(log.matches(&format!("step {step}")).count(), 1, "{log}");
    }
    assert_eq!(artifact_names(&done), ["result.txt"]);
}

#[test]
fn problems_outside_the_job_are_infrastructure_failures() {
    let Some(mut system) = System::start(
        false,
        &[
            "--max-infrastructure-failures",
            "2",
            "--retry-backoff-seconds",
            "1",
        ],
    ) else {
        return;
    };
    system.start_worker("release");
    let input = serve_input(b"unused");

    // An input that cannot be downloaded: tried twice, then given up on.
    let job = system.submit(
        "release",
        "echo never runs",
        120,
        &[("x", format!("{input}/missing"))],
    );
    let done = system.wait_finished(&job);
    assert_eq!(str_of(&done, "outcome"), "infrastructure_failure");
    assert_eq!(
        done.get("infrastructure_failures").unwrap().as_i64(),
        Some(2)
    );
    assert!(
        str_of(&done, "message").contains("input x"),
        "{}",
        str_of(&done, "message")
    );
    assert!(!system.admin_ok(&["log", &job]).contains("never runs"));

    // A job that fails by itself is a build failure, and is not retried.
    let failing = system.submit("release", "exit 3", 120, &[]);
    let done = system.wait_finished(&failing);
    assert_eq!(str_of(&done, "outcome"), "build_failure");
    assert_eq!(done.get("attempt").unwrap().as_i64(), Some(1));
    assert_eq!(done.get("exit_code").unwrap().as_i64(), Some(3));

    // So is one that runs past its timeout.
    let slow = system.submit("release", PLATFORM.wait, 3, &[]);
    let done = system.wait_finished(&slow);
    assert_eq!(str_of(&done, "outcome"), "timeout");
    assert_eq!(done.get("attempt").unwrap().as_i64(), Some(1));
}

#[test]
fn pools_are_kept_apart() {
    let Some(mut system) = System::start(false, &[]) else {
        return;
    };
    system.start_worker("pull-request");
    let release_job = system.submit("release", "echo release work", 120, &[]);
    let pr_job = system.submit("pull-request", "echo pr work", 120, &[]);

    assert_eq!(str_of(&system.wait_finished(&pr_job), "outcome"), "success");
    // The only worker serves pull requests, so the release job waits.
    thread::sleep(Duration::from_secs(3));
    assert_eq!(str_of(&system.status(&release_job), "state"), "queued");

    system.start_worker("release");
    assert_eq!(
        str_of(&system.wait_finished(&release_job), "outcome"),
        "success"
    );
}

#[test]
fn a_drained_worker_finishes_its_job_and_exits_cleanly() {
    let Some(mut system) = System::start(false, &[]) else {
        return;
    };
    let worker = system.start_worker("release");
    let running = system.submit("release", PLATFORM.slow, 120, &[]);
    system.wait_for_log(&running, "step 1");

    // The only worker is worker 1. It is drained in the middle of a job,
    // with another job waiting behind it.
    let listing = system.admin_ok(&["list-workers"]);
    assert!(listing.contains("active"), "{listing}");
    system.admin_ok(&["drain-worker", "1"]);
    let waiting = system.submit("release", "echo later", 120, &[]);
    assert!(system.admin_ok(&["list-workers"]).contains("draining"));

    // The job it was running finishes normally, then the worker exits
    // with status 0 without taking the waiting job.
    let done = system.wait_finished(&running);
    assert_eq!(str_of(&done, "outcome"), "success");
    assert_eq!(artifact_names(&done), ["result.txt"]);
    assert_eq!(
        system.workers[worker].wait_for_exit(Duration::from_secs(60)),
        Some(0)
    );
    assert_eq!(str_of(&system.status(&waiting), "state"), "queued");
    assert_no_job_directories(&system, worker);
    assert!(!system.admin(&["drain-worker", "99"]).status.success());

    // The same worker, started again, is a new worker and takes the job.
    system.restart_worker("release", worker);
    assert_eq!(
        str_of(&system.wait_finished(&waiting), "outcome"),
        "success"
    );
}

#[test]
fn a_restarted_worker_removes_the_container_it_left_behind() {
    let Some(mut system) = System::start(
        false,
        &["--lease-seconds", "4", "--retry-backoff-seconds", "1"],
    ) else {
        return;
    };
    let worker = system.start_worker("release");
    let job = system.submit("release", PLATFORM.wait, 900, &[]);
    system.wait_for_log(&job, "waiting");

    // Killed outright: the container it started keeps running, with ten
    // minutes of waiting still to do.
    system.workers[worker].kill();
    system.restart_worker("release", worker);

    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let log =
            fs::read_to_string(system.dir.join(format!("worker-{worker}.log"))).unwrap_or_default();
        if log.contains("removed a container left by an earlier run") {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the restarted worker did not clean up:\n{log}"
        );
        thread::sleep(Duration::from_millis(250));
    }

    // The job comes round again as a second attempt; cancel it so the
    // test does not wait ten minutes.
    system.wait_for(&job, "a second attempt running", |s| {
        s.get("attempt").and_then(Value::as_i64) == Some(2) && str_of(s, "state") == "running"
    });
    system.admin_ok(&["cancel", &job]);
    assert_eq!(str_of(&system.wait_finished(&job), "outcome"), "cancelled");
    assert_no_job_directories(&system, worker);
}

#[test]
fn the_admin_tool_needs_a_token() {
    let Some(mut system) = System::start(false, &[]) else {
        return;
    };
    let url = format!("http://127.0.0.1:{}", system.admin_port);
    let run = |token_file: Option<&Path>, args: &[&str]| {
        let mut command = Command::new(program("ci-admin"));
        command
            .env_remove("CI_ADMIN_TOKEN_FILE")
            .arg("--admin-url")
            .arg(&url);
        if let Some(file) = token_file {
            command.arg("--token-file").arg(file);
        }
        command.args(args).output().unwrap()
    };

    // No token file at all.
    let output = run(None, &["status", "1"]);
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("a token is needed"));

    // A file holding something that is not a token.
    let wrong = system.dir.join("wrong-token");
    fs::write(&wrong, "not-a-token\n").unwrap();
    let output = run(
        Some(&wrong),
        &["create-worker-token", "--name", "x", "--pool", "release"],
    );
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("401"));
    assert!(output.stdout.is_empty(), "no token may be printed");

    // A second administrator gets a token of their own, which works, and
    // which the first can take away again.
    let second = system.dir.join("second-token");
    fs::write(
        &second,
        system.admin_ok(&["create-admin-token", "--name", "second administrator"]),
    )
    .unwrap();
    assert!(run(
        Some(&second),
        &["create-worker-token", "--name", "x", "--pool", "release"]
    )
    .status
    .success());
    system.admin_ok(&["revoke-admin-token", "2"]);
    assert!(!run(Some(&second), &["status", "1"]).status.success());

    // The coordinator's log says which administrator did what.
    system.start_worker("release");
    let job = system.submit("release", "echo audited", 120, &[]);
    system.wait_finished(&job);
    let log = fs::read_to_string(system.dir.join("coordinator.log")).unwrap();
    assert!(
        log.contains("first admin token, created at start-up"),
        "{log}"
    );
    assert!(log.contains(&format!("submitted job {job}")), "{log}");
    assert!(
        log.contains("admin \"second administrator\": created worker token"),
        "{log}"
    );
}

#[cfg(not(windows))]
mod image {
    pub const BUILD_FILE: &str = "FROM docker.io/library/alpine:3.20\nCOPY marker.txt /marker.txt\nRUN echo image-build-step && cat /marker.txt\n";
    pub const FAILING_BUILD_FILE: &str = "FROM docker.io/library/alpine:3.20\nCOPY marker.txt /marker.txt\nRUN echo doomed-step && exit 9\n";
    pub const SHOW: &str = "cat /marker.txt; cat /job/in/license.dat";
}

#[cfg(windows)]
mod image {
    pub const BUILD_FILE: &str = "FROM mcr.microsoft.com/windows/nanoserver:ltsc2025\nCOPY marker.txt C:/marker.txt\nRUN echo image-build-step && type C:\\marker.txt\n";
    pub const FAILING_BUILD_FILE: &str = "FROM mcr.microsoft.com/windows/nanoserver:ltsc2025\nCOPY marker.txt C:/marker.txt\nRUN echo doomed-step && exit 9\n";
    pub const SHOW: &str = "type C:\\marker.txt& type C:\\job\\in\\license.dat";
}

/// Removes the images a test built, whatever way the test ends.
struct BuiltImages {
    client: ci_container::Client,
    ids: Vec<String>,
}

impl Drop for BuiltImages {
    fn drop(&mut self) {
        for id in &self.ids {
            let _ = self.client.remove_image(id);
        }
    }
}

#[test]
fn an_image_is_built_once_and_jobs_run_in_it() {
    let Some(mut system) = System::start(
        false,
        &[
            "--max-infrastructure-failures",
            "2",
            "--retry-backoff-seconds",
            "1",
        ],
    ) else {
        return;
    };
    system.start_worker("release");
    let mut built = BuiltImages {
        client: ci_container::Client::new(
            ci_container::Endpoint::parse(&system.services.runtime).unwrap(),
        ),
        ids: Vec::new(),
    };
    // The marker makes this run's image different from every other
    // run's, so the build is a real one and not a cache hit.
    let marker = format!("marker-{}-{:?}", std::process::id(), Instant::now());
    let context = |name: &str, build_file: &str| {
        let dir = system.dir.join(name);
        fs::create_dir_all(dir.join("images/test")).unwrap();
        fs::write(dir.join("images/test/Dockerfile"), build_file).unwrap();
        fs::write(dir.join("marker.txt"), format!("{marker}\n")).unwrap();
        system.admin_ok(&[
            "store-context",
            &format!("{name}.tar"),
            dir.to_str().unwrap(),
        ]);
    };
    context("good", image::BUILD_FILE);
    context("bad", image::FAILING_BUILD_FILE);
    let license = system.dir.join("license.dat");
    fs::write(&license, "license-text-for-the-job\n").unwrap();
    system.admin_ok(&["store-file", "license.dat", license.to_str().unwrap()]);
    let listing = system.admin_ok(&["list-files"]);
    for name in ["good.tar", "bad.tar", "license.dat"] {
        assert!(listing.contains(name), "{listing}");
    }

    let definition = |name: &str, generation: i64| {
        Value::object([(
            "build",
            Value::object([
                ("context", Value::from(format!("stored:{name}.tar"))),
                ("build_file", Value::from("images/test/Dockerfile")),
                ("generation", Value::Int(generation)),
            ]),
        )])
    };
    let build_job = |name: &str, generation: i64| {
        Value::object([
            ("kind", Value::from("image_build")),
            ("image", definition(name, generation)),
            ("timeout_seconds", Value::Int(600)),
        ])
    };
    let run_job = |name: &str, generation: i64| {
        Value::object([
            ("image", definition(name, generation)),
            (
                "command",
                Value::strings([PLATFORM.shell[0], PLATFORM.shell[1], image::SHOW]),
            ),
            (
                "inputs",
                Value::Array(vec![Value::object([
                    ("name", Value::from("license.dat")),
                    ("url", Value::from("stored:license.dat")),
                ])]),
            ),
            ("timeout_seconds", Value::Int(120)),
        ])
    };

    // An image build job builds the image and reports its id.
    let job = system.submit_description("release", &build_job("good", 0));
    let done = system.wait_finished(&job);
    assert_eq!(
        str_of(&done, "outcome"),
        "success",
        "{}\n{}",
        done.to_json_pretty(),
        system.admin_ok(&["log", &job])
    );
    let image_id = str_of(&done, "image_id").to_string();
    assert!(image_id.starts_with("sha256:"), "{image_id}");
    built.ids.push(image_id.clone());
    let log = system.admin_ok(&["log", &job]);
    assert!(log.contains("[worker] building the image"), "{log}");
    assert!(log.contains("image-build-step"), "{log}");
    assert!(log.contains(&marker), "{log}");

    // A job that names the same recipe runs in that image without
    // building it again, and reads its stored input.
    let job = system.submit_description("release", &run_job("good", 0));
    let done = system.wait_finished(&job);
    assert_eq!(
        str_of(&done, "outcome"),
        "success",
        "{}",
        done.to_json_pretty()
    );
    assert_eq!(str_of(&done, "image_id"), image_id);
    let log = system.admin_ok(&["log", &job]);
    assert!(log.contains("[worker] the image is already built"), "{log}");
    assert!(!log.contains("image-build-step"), "{log}");
    assert!(
        log.contains(&marker),
        "the job did not run in the built image:\n{log}"
    );
    assert!(log.contains("license-text-for-the-job"), "{log}");

    // Building it again is a success that does nothing.
    let job = system.submit_description("release", &build_job("good", 0));
    let done = system.wait_finished(&job);
    assert_eq!(str_of(&done, "outcome"), "success");
    assert_eq!(str_of(&done, "image_id"), image_id);
    assert!(system
        .admin_ok(&["log", &job])
        .contains("[worker] the image is already built"));

    // A job with a recipe nobody has built yet builds it on demand. A
    // new generation of the same recipe counts as one.
    let job = system.submit_description("release", &run_job("good", 1));
    let done = system.wait_finished(&job);
    assert_eq!(
        str_of(&done, "outcome"),
        "success",
        "{}",
        done.to_json_pretty()
    );
    built.ids.push(str_of(&done, "image_id").to_string());
    let log = system.admin_ok(&["log", &job]);
    assert!(log.contains("[worker] building the image"), "{log}");
    assert!(log.contains(&marker), "{log}");
    assert!(log.contains("license-text-for-the-job"), "{log}");

    // A build file that fails: the job that exists to build it has
    // failed, once and for all.
    let job = system.submit_description("release", &build_job("bad", 0));
    let done = system.wait_finished(&job);
    assert_eq!(
        str_of(&done, "outcome"),
        "build_failure",
        "{}",
        done.to_json_pretty()
    );
    assert_eq!(done.get("attempt").unwrap().as_i64(), Some(1));
    assert!(system.admin_ok(&["log", &job]).contains("doomed-step"));

    // A job that only wanted to run in that image has been let down by
    // something outside itself, and is retried before being given up on.
    let job = system.submit_description("release", &run_job("bad", 0));
    let done = system.wait_finished(&job);
    assert_eq!(
        str_of(&done, "outcome"),
        "infrastructure_failure",
        "{}",
        done.to_json_pretty()
    );
    assert_eq!(done.get("attempt").unwrap().as_i64(), Some(2));
    assert!(
        str_of(&done, "message").contains("building the job's image"),
        "{}",
        str_of(&done, "message")
    );

    // Replacing a stored context changes what the same job builds.
    fs::write(
        system.dir.join("good/marker.txt"),
        format!("{marker}-second\n"),
    )
    .unwrap();
    system.admin_ok(&[
        "store-context",
        "good.tar",
        system.dir.join("good").to_str().unwrap(),
    ]);
    let job = system.submit_description("release", &build_job("good", 0));
    let done = system.wait_finished(&job);
    assert_eq!(
        str_of(&done, "outcome"),
        "success",
        "{}",
        done.to_json_pretty()
    );
    assert_ne!(str_of(&done, "image_id"), image_id);
    built.ids.push(str_of(&done, "image_id").to_string());
    assert!(system
        .admin_ok(&["log", &job])
        .contains(&format!("{marker}-second")));
}

#[test]
fn a_running_image_build_can_be_cancelled() {
    if cfg!(windows) {
        eprintln!("skipped: a build cannot be interrupted over a named pipe");
        return;
    }
    let Some(mut system) = System::start(false, &[]) else {
        return;
    };
    let worker = system.start_worker("release");
    let dir = system.dir.join("slow");
    fs::create_dir_all(&dir).unwrap();
    fs::write(
        dir.join("Dockerfile"),
        format!(
            "FROM docker.io/library/alpine:3.20\nRUN echo slow-build-{} && sleep 600\n",
            std::process::id()
        ),
    )
    .unwrap();
    system.admin_ok(&["store-context", "slow.tar", dir.to_str().unwrap()]);
    let description = Value::object([
        ("kind", Value::from("image_build")),
        (
            "image",
            Value::object([(
                "build",
                Value::object([
                    ("context", Value::from("stored:slow.tar")),
                    ("build_file", Value::from("Dockerfile")),
                ]),
            )]),
        ),
        ("timeout_seconds", Value::Int(900)),
    ]);
    let job = system.submit_description("release", &description);
    system.wait_for_log(&job, "slow-build-");

    let started = Instant::now();
    system.admin_ok(&["cancel", &job]);
    let done = system.wait_finished(&job);
    assert_eq!(str_of(&done, "outcome"), "cancelled");
    assert!(
        started.elapsed() < Duration::from_secs(60),
        "the build was not interrupted"
    );
    assert_no_job_directories(&system, worker);

    // The same build with a short timeout is stopped at the timeout.
    let short = Value::object([
        ("kind", Value::from("image_build")),
        (
            "image",
            Value::object([(
                "build",
                Value::object([
                    ("context", Value::from("stored:slow.tar")),
                    ("build_file", Value::from("Dockerfile")),
                    ("generation", Value::Int(1)),
                ]),
            )]),
        ),
        ("timeout_seconds", Value::Int(4)),
    ]);
    let job = system.submit_description("release", &short);
    let done = system.wait_finished(&job);
    assert_eq!(
        str_of(&done, "outcome"),
        "timeout",
        "{}",
        done.to_json_pretty()
    );
    assert_eq!(done.get("attempt").unwrap().as_i64(), Some(1));
}
