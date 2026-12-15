// Copyright 2026 The ros2ci authors
// SPDX-License-Identifier: Apache-2.0

//! The administrator's command-line tool. It talks to the coordinator's
//! admin API, which listens on a private address.

use std::fs;
use std::io::{self, Read, Write};
use std::process::ExitCode;
use std::thread;
use std::time::Duration;

use ci_http::{Body, Request};
use ci_json::Value;
use ci_net::{Connector, Url};
use ci_openpgp::SigningKey;

/// Prints as the macro of the same name in the standard library does,
/// except when whoever read the output has gone away, as in
/// `ci-admin reconcile-status | head`: then the tool stops quietly, where the
/// standard macro panics.
macro_rules! println {
    () => {
        $crate::print_out(format_args!("\n"))
    };
    ($($arg:tt)*) => {
        $crate::print_out(format_args!("{}\n", format_args!($($arg)*)))
    };
}
macro_rules! print {
    ($($arg:tt)*) => {
        $crate::print_out(format_args!($($arg)*))
    };
}

mod release;

/// The exit status of a program that was writing to a pipe nobody reads
/// any more, as a shell reports it.
const EXIT_PIPE_CLOSED: i32 = 141;

/// What came of writing to standard output. If the reader has gone away
/// there is nobody to tell, and the tool ends here.
fn written<T>(result: io::Result<T>) -> io::Result<T> {
    if matches!(&result, Err(e) if e.kind() == io::ErrorKind::BrokenPipe) {
        std::process::exit(EXIT_PIPE_CLOSED);
    }
    result
}

fn print_out(text: std::fmt::Arguments<'_>) {
    if let Err(e) = written(io::stdout().lock().write_fmt(text)) {
        panic!("failed printing to stdout: {e}");
    }
}

const USAGE: &str = "\
Usage: ci-admin [--admin-url <url>] [--token-file <file>] [--ca-file <file>]
                <command>

A token is of one of three classes. A submitter starts jobs from the
templates and in the pools its token names, and may see, cancel and run
again the jobs it started. An operator may also read everything, cancel
and run again any job, rebuild packages, drain and disconnect workers,
pause pools, hold testing and take the rosdistro in again. An admin may
do everything.

Commands:
  create-worker-token --name <text> --pool <pool>
      Issues an enrolment token for a worker and prints it. The token is
      shown once and cannot be recovered.
  revoke-worker-token <token-id>
      Revokes a worker's enrolment token. Workers that registered with it
      are refused from then on.
  list-workers
      Lists the registered workers: id, pool, platform, when each last
      called, the job it is running, and whether it is draining,
      disconnected, or replaced by a later registration of the same
      worker.
  drain-worker <worker-id>
      Stops a worker cleanly. It finishes the job it is running, takes no
      more, and exits with status 0. A worker that is started
      again registers as a new worker and takes jobs as usual.
  disconnect-worker <worker-id>
      Cuts a worker off by force. It is refused at its next call and
      cannot register again, and the job it was running goes back to the
      queue at once. Nothing is done to the machine: a build that hangs
      there keeps running until someone deals with it.
  reconnect-worker <worker-id>
      Lets a disconnected worker register again.
  pause-pool <pool>
      Gives the workers of a pool no more jobs. Jobs that are running go
      on, and new jobs wait in the queue.
  resume-pool <pool>
      Lets a paused pool go on.
  list-pools
      Lists the pools and which are paused, by whom and since when.
  alerts
      Lists the problems the coordinator knows of and whether each has
      been announced, and for each alert webhook how many messages wait.
  test-alert
      Sends a test event to every alert webhook now and says how each
      answered. The exit status is 1 if any did not take it.
  create-token --name <text> --class <submitter|operator|admin>
               [--pool <pool>]... [--template <template>]...
      Issues a token of the admin API and prints it. Give each person or
      service its own, so that the record says who did what. A
      submitter's token names the pools and the templates it may start
      jobs in, each given once or more; * stands for all.
  create-admin-token --name <text>
      The same as create-token --class admin.
  list-tokens
      Lists the tokens of the admin API: id, class, whether revoked, name,
      and for a submitter its pools and templates.
  revoke-admin-token <token-id>
      Revokes a token of the admin API, of any class.
  whoami
      Says which token this is and what its class is, as JSON.
  calls [--limit <n>]
      Lists the newest calls that changed something or tried to: when,
      which token, what, and how it was answered. Default 100.
  store-template <name> <file>
      Stores a job template under a name, replacing any earlier one. The
      file is JSON: os, arch, pools (a list; the first is used when none
      is asked for), an optional description, parameters (a list, each
      with a name, an optional description, a type of text, bool, int or
      choice, choices for a choice, and an optional default), and job, a
      job description. What is given for the parameters is put in the
      parameters of the job; nothing else of the job can be changed by
      whoever starts it.
  list-templates
      Lists the templates this token may use, as JSON.
  show-template <name>
      Prints one template as JSON.
  delete-template <name>
      Deletes a template. Jobs started from it are not touched.
  start <template> [--pool <pool>] [--param <name>=<value>]... [--wait]
      Starts a job from a template and prints its id. With --wait,
      follows the job's log as submit does.
  rerun <job-id> [--wait]
      Queues a new job that is the same as an earlier one and prints its
      id. A job of the reconciler is not run again this way: rebuild
      the package.
  store-file <name> <file> [--private]
      Stores a file on the coordinator under a name, replacing any earlier
      one. A job reads it by naming it as stored:<name>, and only the
      worker running such a job can download it. With --private, the log
      of a job that reads the file is never published: use it for
      anything a build could print that must not be public.
  store-context <name> <directory>
      Packs a directory into a build context and stores it under a name.
      The same directory contents always make the same context, so an
      unchanged image definition is not rebuilt.
  list-files
      Lists the stored files.
  delete-file <name>
      Deletes a stored file.
  submit --pool <pool> --os <os> --arch <arch> --job <file> [--wait]
      Queues a job from a job description file and prints its id. With
      --wait, follows the job's log until it finishes; the exit status is
      then 0 for success, 1 for a failed job, 2 for an infrastructure
      failure.
  status <job-id>
      Prints a job's state as JSON.
  log <job-id>
      Prints the log of a job's latest attempt.
  artifact <job-id> <path> --output <file>
      Downloads one artifact of a job.
  cancel <job-id>
      Cancels a job.
  release --rosdistro-url <url> --commit <commit> --check-job <file>
          --archive-job <file> [--rosdistro <name>] [--check-pool <pool>]
          [--archive-pool <pool>] [--os <os>] [--arch <arch>]
      Takes the releases of a rosdistro commit into the system. The URL is
      where the rosdistro's files are, without the commit. It runs the
      release check, which looks at every release and builds nothing, and
      then archives the source of each release the archive does not hold.
      A tag that no longer names the commit that was archived is reported.
      The two files describe the jobs; this command adds their parameters.
      Defaults: rosdistro rolling, pools pull-request and release,
      linux/amd64. Exit status 1 when the check found a problem or a
      release could not be archived; nothing is archived after a problem.
  archived [--rosdistro <name>]
      Lists the releases in the source archive, as JSON.
  docs
      Lists the packages whose documentation is held: the version and
      job it is from, its size, and whether the store has it.
  reconcile-config <file>
      Gives the reconciler its settings for one distribution, a JSON
      file: the distribution's name, the rosdistro to follow, the release
      check and source archive jobs, and the targets to build for. A
      second file with another name adds a distribution; one with the
      same name replaces that distribution's settings. From then on it
      takes in each new rosdistro commit and builds and publishes what
      is missing, in dependency order. The tools have settings of their
      own: a file with the kind tools in place of a name. They are
      named tools wherever a distribution is named.
  reconcile-status [--rosdistro <name>] [--all] [--json]
      Shows, for each distribution or for the one named, the rosdistro
      commit being built from, the state of the packages of each target,
      and where its testing stage stands.
      Without --all, only packages that are not up to date are listed.
  reconcile-now [--rosdistro <name>]
      Makes the reconciler take the rosdistro in again now, even if its
      commit has not changed: for one distribution, or for every one.
  rebuild --package <package> [--target <target>] [--rosdistro <name>]
      Has a package built again, on one target or on all targets of a
      distribution. Everything that depends on it is then built again
      too. With more than one distribution, say which with --rosdistro
      or name a target.
  ci-config <file>
      Gives CI its settings, a JSON file: the definitions, each with the
      repositories it is for, the repos file of its workspace, and for
      each platform where its job runs and what it is.
  ci-run <definition> <change> [<change> ...]
      Starts a run that tests the changes together, on every platform of
      the definition. A change is a repository's address followed by
      #<number> for a pull request, @<branch> for a branch or @<commit>
      for a commit: https://github.com/ros2/rcl#1234. Each is tested at
      the commit it is at when the run starts.
  ci-runs [--json]
      Lists the runs, the newest first: a submitter's own, anyone else's
      all.
  ci-status <run> [--json]
      Shows a run: its changes with the commits tested, and the job of
      each platform. Exits with 1 if the run failed.
  ci-cancel <run>
      Cancels a run and its jobs.
  ci-rerun <run>
      Starts a new run of the same changes, each at the commit it is at
      now.
  rebuild-tool <name>
      Has a tool of the build system built again: by one new job, for
      every target of the tools that takes its packages. The tools
      built against it are then built again too.
      The rebuild command is for a distribution's packages and refuses a tool.
  remove-distribution <name>
      Removes the reconciler's settings for a distribution, so that
      nothing more is built for it. Its repositories, its builds and
      its records stay.
  generate-signing-key --user-id <text> --output <file>
      Makes the key that signs repository indexes and writes it to a new
      file that only you can read. It talks to no coordinator and needs
      no token. The coordinator reads the file as --signing-key. The
      user id says whose key it is, conventionally: Name <address>
  create-repository --name <name> --format apt|rpm --version-suffix <text>
                    --architectures <arch>[,<arch>] --source-arch <arch>
                    [--suite <suite>] [--served-as <name>] [--release <dir>]
      Creates an empty, signed package repository. The version suffix
      follows the rebuild counter in package versions: the release code
      name for apt (resolute), the dist tag for RPM (.el10). Source
      packages are taken from the builds of the source architecture. An
      apt repository needs its suite.
      A repository is for one release of an operating system. Several
      are served under one name with --served-as, as the repositories
      of the existing build farm are: apt ones as the suites of one
      repository (ubuntu/testing, with dists/resolute and dists/noble),
      RPM ones each in the directory --release names (rhel/testing/10).
      Without --served-as a repository is served under its own name.
      A repository has three stages, each a whole signed repository of
      its own: <name>/building, which holds every build as soon as it is
      published and is what package builds read; <name>/testing, which
      the coordinator brings up to date when a target has no build
      queued or running; and <name>/main, which only promote changes.
  repository <name> [--stage building|testing|main]
      Prints a repository's settings and what its building stage lists,
      as JSON. With --stage, prints what that stage lists.
  promote [--rosdistro <name>] [--to <record>] [--yes] [--all]
      Makes main list what testing lists, on every target of a
      distribution together; with more than one distribution, --rosdistro
      says which. It first shows what would be added, updated
      and removed on each target, and asks before it does anything; --yes
      answers for you. With --to, sets main back to what it listed after
      an earlier promotion instead. Each promotion is recorded with who
      made it, and the packages of the last few records stay stored so
      that main can be set back to them. --all lists every package that
      changes, not the first twenty of each kind.
  promotions [--stage testing|main]
      Lists the records of promotions, the newest first: main's unless
      --stage says testing's.
  promotion <record>
      Prints one record with the list of builds it left, as JSON.
  hold-testing <target> [--reason <text>]
      Holds the testing stage of a target: nothing is promoted to it
      until release-testing.
  release-testing <target>
      Lifts the hold on a target's testing stage.
  repository-key <name>
      Prints the public key that a repository's index is signed with.
  next-revision --repository <name> --package <package> --version <version>
      Hands out the rebuild counter for the next build of a version of a
      package and prints it: 1 the first time, one more each time after.
      Give it to the build as its revision.
  publish --repository <name> --job <job-id> --package <package>
          --version <version> --revision <n> --name <name> [--name <name>]
          [--built-against <package>=<version>-<n> | --built-against none]
      Publishes the packages a successful job built, into the building
      stage. Each --name is a binary or source package name the build
      may publish; anything else the job built, or a version other than
      the one stated, is refused. Each --built-against names the build
      of a dependency that this one was built against, or none says it
      has no such dependency. A build published without either is never
      promoted to testing, because nothing says what it belongs beside.
      For packages that carry versions of their own, such as the tool
      packages, each name is given with its version, whole, as
      --name <name>=<version>; --version and --revision then only tell
      this build from another of the same packages.

  --admin-url <url>    The coordinator's admin API. Defaults to the
                       CI_ADMIN_URL environment variable, then to
                       http://127.0.0.1:8444.
  --token-file <file>  A file holding a token. Defaults to the
                       CI_ADMIN_TOKEN_FILE environment variable. The
                       coordinator writes the first token to the file
                       admin-token in its data directory.
  --ca-file <file>     More certificate authorities to trust for an
                       https:// admin API, in PEM, beside the public ones.
                       Defaults to the CI_ADMIN_CA_FILE environment
                       variable.
";

struct Admin {
    connector: Connector,
    base: Url,
    /// The `Authorization` header value.
    authorization: String,
}

impl Admin {
    fn call(
        &self,
        method: &str,
        path: &str,
        body: Option<&str>,
    ) -> Result<(u16, ci_http::Response<ci_net::Stream>), String> {
        let url = self.base.with_target(path);
        let host = url.host_header();
        let mut request =
            Request::new(method, &url.target, &host).header("Authorization", &self.authorization);
        if let Some(body) = body {
            request = request
                .header("Content-Type", "application/json")
                .body(Body::Bytes(body.as_bytes()));
        }
        let response = self.connector.send(&url, request).map_err(|e| {
            format!(
                "cannot reach the coordinator's admin API at {}: {e}",
                self.base.host_header()
            )
        })?;
        Ok((response.status, response))
    }

    /// Makes a call that answers with JSON, and fails on an error status.
    fn json(&self, method: &str, path: &str, body: Option<&Value>) -> Result<Value, String> {
        let text = body.map(Value::to_json);
        let (status, mut response) = self.call(method, path, text.as_deref())?;
        let bytes = response.body_bytes(64 << 20).map_err(|e| e.to_string())?;
        let value = ci_json::parse_bytes(&bytes)
            .map_err(|e| format!("the coordinator's reply was not JSON: {e}"))?;
        if !(200..300).contains(&status) {
            let reason = value
                .get("error")
                .and_then(Value::as_str)
                .unwrap_or("no reason given");
            return Err(format!("the coordinator answered {status}: {reason}"));
        }
        Ok(value)
    }

    /// Stores a file on the coordinator under a name.
    fn store(&self, name: &str, path: &std::path::Path, private: bool) -> Result<Value, String> {
        let mut file =
            fs::File::open(path).map_err(|e| format!("cannot read {}: {e}", path.display()))?;
        let size = file.metadata().map_err(|e| e.to_string())?.len();
        let url = self.base.with_target(&format!(
            "/admin/v1/files/{}{}",
            ci_http::percent_encode(name),
            if private { "?private=true" } else { "" }
        ));
        let host = url.host_header();
        let request = Request::new("PUT", &url.target, &host)
            .header("Authorization", &self.authorization)
            .header("Content-Type", "application/octet-stream")
            .body(Body::Sized(&mut file, size));
        let mut response = self.connector.send(&url, request).map_err(|e| {
            format!(
                "cannot reach the coordinator's admin API at {}: {e}",
                self.base.host_header()
            )
        })?;
        let bytes = response.body_bytes(1 << 20).map_err(|e| e.to_string())?;
        let value = ci_json::parse_bytes(&bytes)
            .map_err(|e| format!("the coordinator's reply was not JSON: {e}"))?;
        if response.status != 200 {
            let reason = value
                .get("error")
                .and_then(Value::as_str)
                .unwrap_or("no reason given");
            return Err(format!(
                "the coordinator answered {}: {reason}",
                response.status
            ));
        }
        Ok(value)
    }

    /// Copies everything of a job's log after `from` to standard output,
    /// and returns the new length.
    fn print_log(&self, job_id: i64, from: u64) -> Result<u64, String> {
        let (status, mut response) =
            self.call("GET", &format!("/admin/v1/jobs/{job_id}/log"), None)?;
        if status != 200 {
            return Err(format!("the coordinator answered {status} for the log"));
        }
        // The log is served whole. Skip what was already shown.
        let skipped = io::copy(&mut (&mut response).take(from), &mut io::sink())
            .map_err(|e| e.to_string())?;
        let mut out = io::stdout().lock();
        let copied = written(io::copy(&mut response, &mut out)).map_err(|e| e.to_string())?;
        written(out.flush()).map_err(|e| e.to_string())?;
        Ok(skipped + copied)
    }
}

/// Named options as (name, value) pairs, then positional values.
type Parsed = (Vec<(String, String)>, Vec<String>);

/// Splits arguments into named options and positional values. Every
/// option in `flags` takes no value; every other option takes one.
fn parse_args(args: &[String], flags: &[&str]) -> Result<Parsed, String> {
    let mut options = Vec::new();
    let mut positional = Vec::new();
    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        if let Some(name) = arg.strip_prefix("--") {
            if flags.contains(&name) {
                options.push((name.to_string(), String::new()));
            } else {
                let value = iter.next().ok_or_else(|| format!("{arg} needs a value"))?;
                options.push((name.to_string(), value.clone()));
            }
        } else {
            positional.push(arg.clone());
        }
    }
    Ok((options, positional))
}

/// For a command that takes nothing.
fn no_arguments(args: &[String]) -> Result<(), String> {
    match args.first() {
        Some(arg) => Err(format!("unexpected argument {arg:?}")),
        None => Ok(()),
    }
}

/// Reads what was given for a parameter of a template as its type.
fn typed_parameter(name: &str, kind: &str, text: &str) -> Result<Value, String> {
    match kind {
        "bool" => match text {
            "true" => Ok(Value::Bool(true)),
            "false" => Ok(Value::Bool(false)),
            _ => Err(format!("--param {name}: expected true or false")),
        },
        "int" => text
            .parse::<i64>()
            .map(Value::Int)
            .map_err(|_| format!("--param {name}: expected a whole number")),
        _ => Ok(Value::from(text)),
    }
}

/// Prints the id of a job that was just queued, or follows it.
fn started(admin: &Admin, reply: &Value, follow: bool) -> Result<ExitCode, String> {
    let id = reply
        .get("job_id")
        .and_then(Value::as_i64)
        .ok_or("the reply has no job id")?;
    if follow {
        eprintln!("job {id} queued");
        wait(admin, id)
    } else {
        println!("{id}");
        Ok(ExitCode::SUCCESS)
    }
}

fn option<'a>(options: &'a [(String, String)], name: &str) -> Result<&'a str, String> {
    options
        .iter()
        .find(|(n, _)| n == name)
        .map(|(_, v)| v.as_str())
        .ok_or_else(|| format!("--{name} is required"))
}

fn only_options(options: &[(String, String)], allowed: &[&str]) -> Result<(), String> {
    match options.iter().find(|(n, _)| !allowed.contains(&n.as_str())) {
        Some((name, _)) => Err(format!("unknown option --{name}")),
        None => Ok(()),
    }
}

fn job_id(positional: &[String]) -> Result<i64, String> {
    positional
        .first()
        .and_then(|text| text.parse().ok())
        .filter(|id| *id > 0)
        .ok_or_else(|| "a job id is required".to_string())
}

const CI_RUN_USAGE: &str = "usage: ci-admin ci-run <definition> <change> [<change> ...], where a \
     change is <repository>#<pull request>, <repository>@<branch> or <repository>@<commit>";

/// Prints a CI run: a line for the run, one for each change and one for
/// each platform's job.
fn print_ci_run(run: &Value) {
    let word = |value: &Value, name: &str| {
        value
            .get(name)
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string()
    };
    let list = |name: &str| run.get(name).and_then(Value::as_array).unwrap_or_default();
    println!(
        "run {} of {}: {} ({}; by {})",
        run.get("id").and_then(Value::as_i64).unwrap_or(0),
        word(run, "definition"),
        word(run, "state"),
        word(run, "reason"),
        word(run, "requested_by")
    );
    for member in list("members") {
        println!(
            "  {} {} at {}",
            word(member, "repository"),
            match member.get("pull").and_then(Value::as_i64) {
                Some(number) => format!("#{number}"),
                None => word(member, "ref"),
            },
            word(member, "commit")
        );
    }
    for job in list("jobs") {
        println!(
            "  {:<28} job {} {}",
            word(job, "platform"),
            job.get("job_id").and_then(Value::as_i64).unwrap_or(0),
            match word(job, "outcome").as_str() {
                "" => word(job, "state"),
                outcome => outcome.to_string(),
            }
        );
    }
}

fn main() -> ExitCode {
    let mut args: Vec<String> = std::env::args().skip(1).collect();
    let mut admin_url =
        std::env::var("CI_ADMIN_URL").unwrap_or_else(|_| "http://127.0.0.1:8444".to_string());
    let mut token_file = std::env::var("CI_ADMIN_TOKEN_FILE").ok();
    let mut ca_file = std::env::var("CI_ADMIN_CA_FILE").ok();
    while let Some(name @ ("--admin-url" | "--token-file" | "--ca-file")) =
        args.first().map(String::as_str)
    {
        if args.len() < 2 {
            eprintln!("ci-admin: {name} needs a value");
            return ExitCode::from(64);
        }
        if name == "--admin-url" {
            admin_url = args[1].clone();
        } else if name == "--ca-file" {
            ca_file = Some(args[1].clone());
        } else {
            token_file = Some(args[1].clone());
        }
        args.drain(..2);
    }
    let Some(command) = args.first().cloned() else {
        eprint!("{USAGE}");
        return ExitCode::from(64);
    };
    if matches!(command.as_str(), "--help" | "-h" | "help") {
        print!("{USAGE}");
        return ExitCode::SUCCESS;
    }
    if command == "generate-signing-key" {
        return match generate_signing_key(&args[1..]) {
            Ok(()) => ExitCode::SUCCESS,
            Err(message) => {
                eprintln!("ci-admin: {message}");
                ExitCode::from(3)
            }
        };
    }
    let result = Url::parse(&admin_url)
        .map_err(|e| e.to_string())
        .and_then(|base| {
            let connector = if base.https {
                Connector::with_public_roots(ca_file.as_deref().map(std::path::Path::new))
                    .map_err(|e| e.to_string())?
            } else {
                Connector::plain_only()
            };
            let token_file = token_file
                .ok_or("a token is needed: use --token-file or set CI_ADMIN_TOKEN_FILE")?;
            let token = fs::read_to_string(&token_file)
                .map_err(|e| format!("cannot read {token_file}: {e}"))?
                .trim()
                .to_string();
            if token.is_empty() || token.bytes().any(|b| b.is_ascii_control()) {
                return Err(format!("{token_file} does not hold a token"));
            }
            let admin = Admin {
                connector,
                base,
                authorization: format!("Bearer {token}"),
            };
            run(&admin, &command, &args[1..])
        });
    match result {
        Ok(code) => code,
        Err(message) => {
            eprintln!("ci-admin: {message}");
            ExitCode::from(3)
        }
    }
}

fn run(admin: &Admin, command: &str, args: &[String]) -> Result<ExitCode, String> {
    match command {
        "create-worker-token" => {
            let (options, positional) = parse_args(args, &[])?;
            only_options(&options, &["name", "pool"])?;
            if !positional.is_empty() {
                return Err(format!("unexpected argument {:?}", positional[0]));
            }
            let reply = admin.json(
                "POST",
                "/admin/v1/worker-tokens",
                Some(&Value::object([
                    ("name", Value::from(option(&options, "name")?)),
                    ("pool", Value::from(option(&options, "pool")?)),
                ])),
            )?;
            println!(
                "{}",
                reply
                    .get("token")
                    .and_then(Value::as_str)
                    .ok_or("the reply has no token")?
            );
            Ok(ExitCode::SUCCESS)
        }
        "create-admin-token" => {
            let (options, positional) = parse_args(args, &[])?;
            only_options(&options, &["name"])?;
            if !positional.is_empty() {
                return Err(format!("unexpected argument {:?}", positional[0]));
            }
            let reply = admin.json(
                "POST",
                "/admin/v1/admin-tokens",
                Some(&Value::object([(
                    "name",
                    Value::from(option(&options, "name")?),
                )])),
            )?;
            // The id, for revoking the token later, goes to standard error
            // so that standard output holds only the token.
            eprintln!(
                "token id {}",
                reply.get("token_id").and_then(Value::as_i64).unwrap_or(0)
            );
            println!(
                "{}",
                reply
                    .get("token")
                    .and_then(Value::as_str)
                    .ok_or("the reply has no token")?
            );
            Ok(ExitCode::SUCCESS)
        }
        "revoke-admin-token" | "revoke-worker-token" => {
            let (options, positional) = parse_args(args, &[])?;
            only_options(&options, &[])?;
            let id = positional
                .first()
                .and_then(|text| text.parse::<i64>().ok())
                .filter(|id| *id > 0)
                .ok_or("a token id is required")?;
            let kind = if command == "revoke-admin-token" {
                "admin-tokens"
            } else {
                "worker-tokens"
            };
            admin.json("POST", &format!("/admin/v1/{kind}/{id}/revoke"), None)?;
            eprintln!("token {id} revoked");
            Ok(ExitCode::SUCCESS)
        }
        "store-file" | "store-context" => {
            let (options, positional) = parse_args(args, &["private"])?;
            only_options(
                &options,
                if command == "store-file" {
                    &["private"]
                } else {
                    &[]
                },
            )?;
            let private = options.iter().any(|(name, _)| name == "private");
            let [name, path] = positional.as_slice() else {
                return Err(format!("{command} takes a name and a path"));
            };
            let reply = if command == "store-file" {
                admin.store(name, std::path::Path::new(path), private)?
            } else {
                // Packed to a temporary file beside nothing of value, and
                // removed whether or not the upload works.
                let packed = std::env::temp_dir()
                    .join(format!("ci-admin-context-{}.tar", std::process::id()));
                let result = pack_context(std::path::Path::new(path), &packed)
                    .and_then(|()| admin.store(name, &packed, false));
                let _ = fs::remove_file(&packed);
                result?
            };
            // The hash identifies the contents; for a build context it
            // decides whether an image has to be rebuilt.
            println!(
                "{} {}",
                reply.get("sha256").and_then(Value::as_str).unwrap_or("?"),
                reply.get("name").and_then(Value::as_str).unwrap_or(name)
            );
            Ok(ExitCode::SUCCESS)
        }
        "list-workers" => {
            let (options, positional) = parse_args(args, &[])?;
            only_options(&options, &[])?;
            if !positional.is_empty() {
                return Err(format!("unexpected argument {:?}", positional[0]));
            }
            let reply = admin.json("GET", "/admin/v1/workers", None)?;
            println!(
                "{:>6}  {:<16} {:<16} {:<20}  {:>6}  {:<12} TOKEN",
                "WORKER", "POOL", "PLATFORM", "LAST SEEN", "JOB", "STATE"
            );
            for worker in reply
                .get("workers")
                .and_then(Value::as_array)
                .unwrap_or(&[])
            {
                let text = |key: &str| worker.get(key).and_then(Value::as_str).unwrap_or("?");
                let is = |key: &str| worker.get(key) == Some(&Value::Bool(true));
                let state = if is("disconnected") {
                    "disconnected"
                } else if is("replaced") {
                    "replaced"
                } else if is("draining") {
                    "draining"
                } else {
                    "active"
                };
                println!(
                    "{:>6}  {:<16} {:<16} {:<20}  {:>6}  {:<12} {} ({})",
                    worker.get("worker_id").and_then(Value::as_i64).unwrap_or(0),
                    text("pool"),
                    format!("{}/{}", text("os"), text("arch")),
                    text("last_seen_at"),
                    worker
                        .get("job_id")
                        .and_then(Value::as_i64)
                        .map_or("-".to_string(), |id| id.to_string()),
                    state,
                    worker.get("token_id").and_then(Value::as_i64).unwrap_or(0),
                    text("token_name"),
                );
            }
            Ok(ExitCode::SUCCESS)
        }
        "create-token" => {
            let (options, positional) = parse_args(args, &[])?;
            only_options(&options, &["name", "class", "pool", "template"])?;
            if !positional.is_empty() {
                return Err(format!("unexpected argument {:?}", positional[0]));
            }
            let all = |name: &str| -> Vec<&str> {
                options
                    .iter()
                    .filter(|(n, _)| n == name)
                    .map(|(_, v)| v.as_str())
                    .collect()
            };
            let mut body = vec![
                ("name", Value::from(option(&options, "name")?)),
                ("class", Value::from(option(&options, "class")?)),
            ];
            if !all("pool").is_empty() {
                body.push(("pools", Value::strings(all("pool"))));
            }
            if !all("template").is_empty() {
                body.push(("templates", Value::strings(all("template"))));
            }
            let reply = admin.json("POST", "/admin/v1/admin-tokens", Some(&Value::object(body)))?;
            eprintln!(
                "token id {}",
                reply.get("token_id").and_then(Value::as_i64).unwrap_or(0)
            );
            println!(
                "{}",
                reply
                    .get("token")
                    .and_then(Value::as_str)
                    .ok_or("the reply has no token")?
            );
            Ok(ExitCode::SUCCESS)
        }
        "list-tokens" => {
            no_arguments(args)?;
            let reply = admin.json("GET", "/admin/v1/admin-tokens", None)?;
            println!("{:>6}  {:<10} {:<8} NAME", "TOKEN", "CLASS", "STATE");
            for token in reply.get("tokens").and_then(Value::as_array).unwrap_or(&[]) {
                let text = |key: &str| token.get(key).and_then(Value::as_str).unwrap_or("?");
                let list = |key: &str| {
                    token
                        .get(key)
                        .and_then(Value::as_array)
                        .unwrap_or(&[])
                        .iter()
                        .filter_map(Value::as_str)
                        .collect::<Vec<_>>()
                        .join(" ")
                };
                let revoked = token.get("revoked") == Some(&Value::Bool(true));
                let limits = if text("class") == "submitter" {
                    format!(
                        "  (pools: {}; templates: {})",
                        list("pools"),
                        list("templates")
                    )
                } else {
                    String::new()
                };
                println!(
                    "{:>6}  {:<10} {:<8} {}{limits}",
                    token.get("token_id").and_then(Value::as_i64).unwrap_or(0),
                    text("class"),
                    if revoked { "revoked" } else { "active" },
                    text("name"),
                );
            }
            Ok(ExitCode::SUCCESS)
        }
        "whoami" | "list-templates" => {
            no_arguments(args)?;
            let path = if command == "whoami" {
                "/admin/v1/whoami"
            } else {
                "/admin/v1/templates"
            };
            print!("{}", admin.json("GET", path, None)?.to_json_pretty());
            Ok(ExitCode::SUCCESS)
        }
        "calls" => {
            let (options, positional) = parse_args(args, &[])?;
            only_options(&options, &["limit"])?;
            if !positional.is_empty() {
                return Err(format!("unexpected argument {:?}", positional[0]));
            }
            let limit = match option(&options, "limit") {
                Ok(text) => text
                    .parse::<u32>()
                    .map_err(|_| "--limit must be a number".to_string())?,
                Err(_) => 100,
            };
            let reply = admin.json("GET", &format!("/admin/v1/calls?limit={limit}"), None)?;
            for call in reply.get("calls").and_then(Value::as_array).unwrap_or(&[]) {
                let text = |key: &str| call.get(key).and_then(Value::as_str).unwrap_or("?");
                println!(
                    "{}  {:>3}  {:<6} {}  by {} {} ({}){}",
                    text("at"),
                    call.get("status").and_then(Value::as_i64).unwrap_or(0),
                    text("method"),
                    text("path"),
                    text("class"),
                    call.get("token_id").and_then(Value::as_i64).unwrap_or(0),
                    text("token_name"),
                    match text("action") {
                        "" | "?" => String::new(),
                        action => format!(": {action}"),
                    },
                );
            }
            Ok(ExitCode::SUCCESS)
        }
        "store-template" => {
            let (options, positional) = parse_args(args, &[])?;
            only_options(&options, &[])?;
            let [name, path] = positional.as_slice() else {
                return Err("store-template takes a name and a file".to_string());
            };
            let text = fs::read_to_string(path).map_err(|e| format!("cannot read {path}: {e}"))?;
            let document = ci_json::parse(&text).map_err(|e| format!("{path}: {e}"))?;
            admin.json(
                "PUT",
                &format!("/admin/v1/templates/{}", ci_http::percent_encode(name)),
                Some(&document),
            )?;
            eprintln!("template {name} stored");
            Ok(ExitCode::SUCCESS)
        }
        "show-template" | "delete-template" => {
            let (options, positional) = parse_args(args, &[])?;
            only_options(&options, &[])?;
            let [name] = positional.as_slice() else {
                return Err(format!("{command} takes the name of a template"));
            };
            let path = format!("/admin/v1/templates/{}", ci_http::percent_encode(name));
            if command == "show-template" {
                print!("{}", admin.json("GET", &path, None)?.to_json_pretty());
            } else {
                admin.json("DELETE", &path, None)?;
                eprintln!("template {name} deleted");
            }
            Ok(ExitCode::SUCCESS)
        }
        "start" => {
            let (options, positional) = parse_args(args, &["wait"])?;
            only_options(&options, &["pool", "param", "wait"])?;
            let [name] = positional.as_slice() else {
                return Err("start takes the name of a template".to_string());
            };
            let path = format!("/admin/v1/templates/{}", ci_http::percent_encode(name));
            // The template says of what type each parameter is.
            let template = admin.json("GET", &path, None)?;
            let listed = template
                .get("parameters")
                .and_then(Value::as_array)
                .unwrap_or(&[]);
            let mut parameters = Vec::new();
            for (_, pair) in options.iter().filter(|(n, _)| n == "param") {
                let (key, text) = pair
                    .split_once('=')
                    .ok_or_else(|| format!("--param {pair}: expected name=value"))?;
                let kind = listed
                    .iter()
                    .find(|p| p.get("name").and_then(Value::as_str) == Some(key))
                    .and_then(|p| p.get("type"))
                    .and_then(Value::as_str)
                    .ok_or_else(|| format!("template {name} has no parameter {key}"))?;
                parameters.push((key, typed_parameter(key, kind, text)?));
            }
            let mut body = vec![("parameters", Value::object(parameters))];
            if let Ok(pool) = option(&options, "pool") {
                body.push(("pool", Value::from(pool)));
            }
            let reply = admin.json("POST", &format!("{path}/jobs"), Some(&Value::object(body)))?;
            started(admin, &reply, options.iter().any(|(n, _)| n == "wait"))
        }
        "rerun" => {
            let (options, positional) = parse_args(args, &["wait"])?;
            only_options(&options, &["wait"])?;
            let reply = admin.json(
                "POST",
                &format!("/admin/v1/jobs/{}/rerun", job_id(&positional)?),
                None,
            )?;
            started(admin, &reply, options.iter().any(|(n, _)| n == "wait"))
        }
        "disconnect-worker" | "reconnect-worker" => {
            let (options, positional) = parse_args(args, &[])?;
            only_options(&options, &[])?;
            let id = positional
                .first()
                .and_then(|text| text.parse::<i64>().ok())
                .filter(|id| *id > 0)
                .ok_or("a worker id is required")?;
            if command == "disconnect-worker" {
                let reply =
                    admin.json("POST", &format!("/admin/v1/workers/{id}/disconnect"), None)?;
                match reply.get("job_id").and_then(Value::as_i64) {
                    Some(job) => {
                        eprintln!("worker {id} is disconnected; job {job} goes back to the queue")
                    }
                    None => eprintln!("worker {id} is disconnected"),
                }
            } else {
                admin.json("POST", &format!("/admin/v1/workers/{id}/reconnect"), None)?;
                eprintln!("worker {id} may register again");
            }
            Ok(ExitCode::SUCCESS)
        }
        "pause-pool" | "resume-pool" => {
            let (options, positional) = parse_args(args, &[])?;
            only_options(&options, &[])?;
            let [pool] = positional.as_slice() else {
                return Err(format!("{command} takes the name of a pool"));
            };
            let action = if command == "pause-pool" {
                "pause"
            } else {
                "resume"
            };
            admin.json(
                "POST",
                &format!("/admin/v1/pools/{}/{action}", ci_http::percent_encode(pool)),
                None,
            )?;
            if command == "pause-pool" {
                eprintln!("pool {pool} is paused");
            } else {
                eprintln!("pool {pool} goes on");
            }
            Ok(ExitCode::SUCCESS)
        }
        "list-pools" => {
            no_arguments(args)?;
            let reply = admin.json("GET", "/admin/v1/pools", None)?;
            println!("{:<16} STATE", "POOL");
            for pool in reply.get("pools").and_then(Value::as_array).unwrap_or(&[]) {
                let text = |key: &str| pool.get(key).and_then(Value::as_str).unwrap_or("?");
                if pool.get("paused") == Some(&Value::Bool(true)) {
                    println!(
                        "{:<16} paused since {} by {}",
                        text("pool"),
                        text("paused_at"),
                        text("paused_by")
                    );
                } else {
                    println!("{:<16} active", text("pool"));
                }
            }
            Ok(ExitCode::SUCCESS)
        }
        "alerts" => {
            let (options, positional) = parse_args(args, &[])?;
            only_options(&options, &[])?;
            if !positional.is_empty() {
                return Err(format!("unexpected argument {:?}", positional[0]));
            }
            let reply = admin.json("GET", "/admin/v1/alerts", None)?;
            let list = |key: &str| reply.get(key).and_then(Value::as_array).unwrap_or(&[]);
            let number = |value: &Value, key: &str| value.get(key).and_then(Value::as_i64);
            println!(
                "A problem is announced after {} seconds and cleared after {} seconds.",
                number(&reply, "announce_after_seconds").unwrap_or(0),
                number(&reply, "clear_after_seconds").unwrap_or(0)
            );
            if list("webhooks").is_empty() {
                println!("No alert webhook is set: nobody is told.");
            }
            for webhook in list("webhooks") {
                let text = |key: &str| webhook.get(key).and_then(Value::as_str).unwrap_or("");
                match number(webhook, "messages_waiting").unwrap_or(0) {
                    0 => println!("webhook at {}: nothing waits", text("host")),
                    waiting => println!(
                        "webhook at {}: {waiting} message(s) wait, the oldest for {} seconds; last error: {}",
                        text("host"),
                        number(webhook, "oldest_waiting_seconds").unwrap_or(0),
                        text("last_error")
                    ),
                }
            }
            if list("problems").is_empty() {
                println!("No problems.");
            }
            for problem in list("problems") {
                let text = |key: &str| problem.get(key).and_then(Value::as_str).unwrap_or("");
                println!(
                    "{}  since {}  {}{}\n    {}",
                    text("id"),
                    text("since"),
                    match problem.get("announced_at").and_then(Value::as_str) {
                        Some(at) => format!("announced {at}"),
                        None => "not announced yet".to_string(),
                    },
                    if problem.get("standing") == Some(&Value::Bool(true)) {
                        ""
                    } else {
                        ", no longer seen"
                    },
                    text("text")
                );
            }
            Ok(ExitCode::SUCCESS)
        }
        "test-alert" => {
            let (options, positional) = parse_args(args, &[])?;
            only_options(&options, &[])?;
            if !positional.is_empty() {
                return Err(format!("unexpected argument {:?}", positional[0]));
            }
            let reply = admin.json("POST", "/admin/v1/alerts/test", None)?;
            let webhooks = reply
                .get("webhooks")
                .and_then(Value::as_array)
                .unwrap_or(&[]);
            if webhooks.is_empty() {
                return Err("the coordinator has no alert webhook; give it --alert-url".to_string());
            }
            let mut failed = false;
            for webhook in webhooks {
                let text = |key: &str| webhook.get(key).and_then(Value::as_str).unwrap_or("");
                if webhook.get("delivered") == Some(&Value::Bool(true)) {
                    println!("webhook at {}: took the test event", text("host"));
                } else {
                    failed = true;
                    println!("webhook at {}: {}", text("host"), text("error"));
                }
            }
            Ok(if failed {
                ExitCode::from(1)
            } else {
                ExitCode::SUCCESS
            })
        }
        "drain-worker" => {
            let (options, positional) = parse_args(args, &[])?;
            only_options(&options, &[])?;
            let id = positional
                .first()
                .and_then(|text| text.parse::<i64>().ok())
                .filter(|id| *id > 0)
                .ok_or("a worker id is required")?;
            admin.json("POST", &format!("/admin/v1/workers/{id}/drain"), None)?;
            eprintln!("worker {id} is draining");
            Ok(ExitCode::SUCCESS)
        }
        "list-files" => {
            let (options, positional) = parse_args(args, &[])?;
            only_options(&options, &[])?;
            if !positional.is_empty() {
                return Err(format!("unexpected argument {:?}", positional[0]));
            }
            let reply = admin.json("GET", "/admin/v1/files", None)?;
            for file in reply.get("files").and_then(Value::as_array).unwrap_or(&[]) {
                println!(
                    "{} {:>12} {}{}",
                    file.get("sha256").and_then(Value::as_str).unwrap_or("?"),
                    file.get("size").and_then(Value::as_i64).unwrap_or(0),
                    file.get("name").and_then(Value::as_str).unwrap_or("?"),
                    if file.get("private").and_then(Value::as_bool) == Some(true) {
                        " (private)"
                    } else {
                        ""
                    }
                );
            }
            Ok(ExitCode::SUCCESS)
        }
        "delete-file" => {
            let (options, positional) = parse_args(args, &[])?;
            only_options(&options, &[])?;
            let [name] = positional.as_slice() else {
                return Err("delete-file takes a name".to_string());
            };
            admin.json(
                "DELETE",
                &format!("/admin/v1/files/{}", ci_http::percent_encode(name)),
                None,
            )?;
            eprintln!("{name} deleted");
            Ok(ExitCode::SUCCESS)
        }
        "submit" => {
            let (options, positional) = parse_args(args, &["wait"])?;
            only_options(&options, &["pool", "os", "arch", "job", "wait"])?;
            if !positional.is_empty() {
                return Err(format!("unexpected argument {:?}", positional[0]));
            }
            let path = option(&options, "job")?;
            let text = fs::read_to_string(path).map_err(|e| format!("cannot read {path}: {e}"))?;
            let description = ci_json::parse(&text).map_err(|e| format!("{path}: {e}"))?;
            let reply = admin.json(
                "POST",
                "/admin/v1/jobs",
                Some(&Value::object([
                    ("pool", Value::from(option(&options, "pool")?)),
                    ("os", Value::from(option(&options, "os")?)),
                    ("arch", Value::from(option(&options, "arch")?)),
                    ("description", description),
                ])),
            )?;
            let id = reply
                .get("job_id")
                .and_then(Value::as_i64)
                .ok_or("the reply has no job id")?;
            if options.iter().any(|(n, _)| n == "wait") {
                eprintln!("job {id} queued");
                wait(admin, id)
            } else {
                println!("{id}");
                Ok(ExitCode::SUCCESS)
            }
        }
        "status" => {
            let (options, positional) = parse_args(args, &[])?;
            only_options(&options, &[])?;
            let status = admin.json(
                "GET",
                &format!("/admin/v1/jobs/{}", job_id(&positional)?),
                None,
            )?;
            print!("{}", status.to_json_pretty());
            Ok(ExitCode::SUCCESS)
        }
        "log" => {
            let (options, positional) = parse_args(args, &[])?;
            only_options(&options, &[])?;
            admin.print_log(job_id(&positional)?, 0)?;
            Ok(ExitCode::SUCCESS)
        }
        "cancel" => {
            let (options, positional) = parse_args(args, &[])?;
            only_options(&options, &[])?;
            let status = admin.json(
                "POST",
                &format!("/admin/v1/jobs/{}/cancel", job_id(&positional)?),
                None,
            )?;
            print!("{}", status.to_json_pretty());
            Ok(ExitCode::SUCCESS)
        }
        "artifact" => {
            let (options, positional) = parse_args(args, &[])?;
            only_options(&options, &["output"])?;
            let id = job_id(&positional)?;
            let name = positional.get(1).ok_or("an artifact path is required")?;
            let output = option(&options, "output")?;
            let encoded: Vec<String> = name.split('/').map(ci_http::percent_encode).collect();
            let (status, mut response) = admin.call(
                "GET",
                &format!("/admin/v1/jobs/{id}/artifacts/{}", encoded.join("/")),
                None,
            )?;
            if status != 200 {
                return Err(format!(
                    "the coordinator answered {status} for that artifact"
                ));
            }
            let mut file =
                fs::File::create(output).map_err(|e| format!("cannot create {output}: {e}"))?;
            io::copy(&mut response, &mut file)
                .map_err(|e| format!("downloading to {output}: {e}"))?;
            Ok(ExitCode::SUCCESS)
        }
        "release" => {
            let (options, positional) = parse_args(args, &[])?;
            only_options(
                &options,
                &[
                    "rosdistro-url",
                    "commit",
                    "check-job",
                    "archive-job",
                    "rosdistro",
                    "check-pool",
                    "archive-pool",
                    "os",
                    "arch",
                ],
            )?;
            if !positional.is_empty() {
                return Err(format!("unexpected argument {:?}", positional[0]));
            }
            let or = |name: &str, default: &'static str| option(&options, name).unwrap_or(default);
            let commit = option(&options, "commit")?;
            if commit.is_empty() || !commit.bytes().all(|b| b.is_ascii_alphanumeric()) {
                return Err("--commit must be a commit id".to_string());
            }
            release::release(
                admin,
                &release::Options {
                    rosdistro_url: option(&options, "rosdistro-url")?,
                    commit,
                    rosdistro: or("rosdistro", "rolling"),
                    check_job: option(&options, "check-job")?,
                    archive_job: option(&options, "archive-job")?,
                    check_pool: or("check-pool", "pull-request"),
                    archive_pool: or("archive-pool", "release"),
                    os: or("os", "linux"),
                    arch: or("arch", "amd64"),
                },
            )
        }
        "docs" => {
            let (options, positional) = parse_args(args, &[])?;
            only_options(&options, &[])?;
            if !positional.is_empty() {
                return Err(format!("unexpected argument {:?}", positional[0]));
            }
            let reply = admin.json("GET", "/admin/v1/docs", None)?;
            let docs = reply
                .get("docs")
                .and_then(Value::as_array)
                .unwrap_or_default();
            let word = |entry: &Value, name: &str| {
                entry
                    .get(name)
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string()
            };
            for entry in docs {
                println!(
                    "{:<10} {:<40} {:<12} job {:<6} {:>5} files {:>9} bytes  {}",
                    word(entry, "rosdistro"),
                    word(entry, "package"),
                    word(entry, "version"),
                    entry.get("job_id").and_then(Value::as_i64).unwrap_or(0),
                    entry.get("files").and_then(Value::as_i64).unwrap_or(0),
                    entry.get("bytes").and_then(Value::as_i64).unwrap_or(0),
                    if entry.get("stored").and_then(Value::as_bool) == Some(true) {
                        "stored"
                    } else {
                        "not stored"
                    },
                );
            }
            println!("{} packages have documentation", docs.len());
            Ok(ExitCode::SUCCESS)
        }
        "archived" => {
            let (options, positional) = parse_args(args, &[])?;
            only_options(&options, &["rosdistro"])?;
            if !positional.is_empty() {
                return Err(format!("unexpected argument {:?}", positional[0]));
            }
            let rosdistro = option(&options, "rosdistro").unwrap_or("rolling");
            let archived = admin.json(
                "GET",
                &format!("/admin/v1/archive/{}", ci_http::percent_encode(rosdistro)),
                None,
            )?;
            print!("{}", archived.to_json_pretty());
            Ok(ExitCode::SUCCESS)
        }
        "reconcile-config" => {
            let (options, positional) = parse_args(args, &[])?;
            only_options(&options, &[])?;
            let path = positional.first().ok_or("a settings file is required")?;
            let text = fs::read_to_string(path).map_err(|e| format!("cannot read {path}: {e}"))?;
            let config = ci_json::parse(&text).map_err(|e| format!("{path}: {e}"))?;
            admin.json("PUT", "/admin/v1/reconciler", Some(&config))?;
            Ok(ExitCode::SUCCESS)
        }
        "reconcile-now" => {
            let (options, positional) = parse_args(args, &[])?;
            only_options(&options, &["rosdistro"])?;
            if !positional.is_empty() {
                return Err(format!("unexpected argument {:?}", positional[0]));
            }
            let body = match option(&options, "rosdistro") {
                Ok(name) => Value::object([("rosdistro", Value::from(name))]),
                Err(_) => Value::Object(Vec::new()),
            };
            admin.json("POST", "/admin/v1/reconciler/intake", Some(&body))?;
            Ok(ExitCode::SUCCESS)
        }
        "remove-distribution" => {
            let (options, positional) = parse_args(args, &[])?;
            only_options(&options, &[])?;
            let name = positional.first().ok_or("a distribution is required")?;
            admin.json(
                "DELETE",
                &format!(
                    "/admin/v1/reconciler/distributions/{}",
                    ci_http::percent_encode(name)
                ),
                None,
            )?;
            Ok(ExitCode::SUCCESS)
        }
        "rebuild" => {
            let (options, positional) = parse_args(args, &[])?;
            only_options(&options, &["package", "target", "rosdistro"])?;
            if !positional.is_empty() {
                return Err(format!("unexpected argument {:?}", positional[0]));
            }
            let mut body = vec![("package", Value::from(option(&options, "package")?))];
            if let Ok(target) = option(&options, "target") {
                body.push(("target", Value::from(target)));
            }
            if let Ok(rosdistro) = option(&options, "rosdistro") {
                body.push(("rosdistro", Value::from(rosdistro)));
            }
            admin.json(
                "POST",
                "/admin/v1/reconciler/rebuild",
                Some(&Value::object(body)),
            )?;
            Ok(ExitCode::SUCCESS)
        }
        "ci-config" => {
            let (options, positional) = parse_args(args, &[])?;
            only_options(&options, &[])?;
            let [file] = positional.as_slice() else {
                return Err("usage: ci-admin ci-config <file>".to_string());
            };
            let text = std::fs::read_to_string(file).map_err(|e| format!("{file}: {e}"))?;
            let settings = ci_json::parse(&text).map_err(|e| format!("{file}: {e}"))?;
            admin.json("PUT", "/admin/v1/ci", Some(&settings))?;
            Ok(ExitCode::SUCCESS)
        }
        "ci-run" => {
            let (options, positional) = parse_args(args, &[])?;
            only_options(&options, &[])?;
            let [definition, changes @ ..] = positional.as_slice() else {
                return Err(CI_RUN_USAGE.to_string());
            };
            if changes.is_empty() {
                return Err(CI_RUN_USAGE.to_string());
            }
            let mut named = Vec::new();
            for change in changes {
                // The last # or @ divides: an address has neither after
                // its repository's name.
                let at = change
                    .rfind(['#', '@'])
                    .filter(|at| *at > 0 && *at + 1 < change.len())
                    .ok_or_else(|| format!("{change}: {CI_RUN_USAGE}"))?;
                let (repository, which) = (&change[..at], &change[at + 1..]);
                let is_commit = which.len() == 40 && which.chars().all(|c| c.is_ascii_hexdigit());
                let what = if change.as_bytes()[at] == b'#' {
                    let number: i64 = which
                        .parse()
                        .map_err(|_| format!("{change}: after # comes a pull request's number"))?;
                    ("pull", Value::Int(number))
                } else if is_commit {
                    ("commit", Value::from(which))
                } else {
                    ("branch", Value::from(which))
                };
                named.push(Value::object([
                    ("repository", Value::from(repository)),
                    what,
                ]));
            }
            let run = admin.json(
                "POST",
                "/admin/v1/ci/runs",
                Some(&Value::object([
                    ("definition", Value::from(definition.as_str())),
                    ("changes", Value::Array(named)),
                ])),
            )?;
            print_ci_run(&run);
            Ok(ExitCode::SUCCESS)
        }
        "ci-runs" => {
            let (options, positional) = parse_args(args, &["json"])?;
            only_options(&options, &["json"])?;
            if !positional.is_empty() {
                return Err(format!("unexpected argument {:?}", positional[0]));
            }
            let listed = admin.json("GET", "/admin/v1/ci/runs", None)?;
            if options.iter().any(|(name, _)| name == "json") {
                print!("{}", listed.to_json_pretty());
                return Ok(ExitCode::SUCCESS);
            }
            for run in listed
                .get("runs")
                .and_then(Value::as_array)
                .unwrap_or_default()
            {
                print_ci_run(run);
            }
            Ok(ExitCode::SUCCESS)
        }
        "ci-status" | "ci-cancel" | "ci-rerun" => {
            let (options, positional) = parse_args(args, &["json"])?;
            only_options(&options, &["json"])?;
            let [run] = positional.as_slice() else {
                return Err(format!("usage: ci-admin {command} <run>"));
            };
            let id: i64 = run
                .parse()
                .map_err(|_| format!("{run} is not the number of a run"))?;
            let (method, path) = match command {
                "ci-status" => ("GET", format!("/admin/v1/ci/runs/{id}")),
                "ci-cancel" => ("POST", format!("/admin/v1/ci/runs/{id}/cancel")),
                _ => ("POST", format!("/admin/v1/ci/runs/{id}/rerun")),
            };
            let run = admin.json(method, &path, None)?;
            if options.iter().any(|(name, _)| name == "json") {
                print!("{}", run.to_json_pretty());
            } else {
                print_ci_run(&run);
            }
            // The status of a run that did not pass is a failure to a
            // script that waits on it.
            Ok(match run.get("state").and_then(Value::as_str) {
                Some("failed") if command == "ci-status" => ExitCode::from(1),
                _ => ExitCode::SUCCESS,
            })
        }
        "rebuild-tool" => {
            let (options, positional) = parse_args(args, &[])?;
            only_options(&options, &[])?;
            let [tool] = positional.as_slice() else {
                return Err("usage: ci-admin rebuild-tool <name>".to_string());
            };
            let reply = admin.json(
                "POST",
                "/admin/v1/reconciler/tools/rebuild",
                Some(&Value::object([("tool", Value::from(tool.as_str()))])),
            )?;
            println!(
                "rebuild of the tool {tool} asked for on {} target(s)",
                reply.get("targets").and_then(Value::as_i64).unwrap_or(0)
            );
            Ok(ExitCode::SUCCESS)
        }
        "reconcile-status" => {
            let (options, positional) = parse_args(args, &["all", "json"])?;
            only_options(&options, &["all", "json", "rosdistro"])?;
            if !positional.is_empty() {
                return Err(format!("unexpected argument {:?}", positional[0]));
            }
            let mut status = admin.json("GET", "/admin/v1/reconciler", None)?;
            if let Ok(only) = option(&options, "rosdistro") {
                let named = |d: &&Value| d.get("rosdistro").and_then(Value::as_str) == Some(only);
                let kept: Vec<Value> = status
                    .get("distributions")
                    .and_then(Value::as_array)
                    .unwrap_or_default()
                    .iter()
                    .filter(named)
                    .cloned()
                    .collect();
                // The tools are named as a distribution is.
                let tools = status.get("tools").filter(named).cloned();
                if kept.is_empty() && tools.is_none() {
                    return Err(format!("there is no distribution named {only}"));
                }
                status = Value::object([
                    ("distributions", Value::Array(kept)),
                    ("tools", tools.unwrap_or(Value::Null)),
                ]);
            }
            if options.iter().any(|(name, _)| name == "json") {
                print!("{}", status.to_json_pretty());
                return Ok(ExitCode::SUCCESS);
            }
            let all = options.iter().any(|(name, _)| name == "all");
            let word = |value: &Value, name: &str| {
                value
                    .get(name)
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string()
            };
            let list = |value: &Value, name: &str| {
                value
                    .get(name)
                    .and_then(Value::as_array)
                    .unwrap_or_default()
                    .to_vec()
            };
            // The tools first, as the distributions wait for them.
            let mut shown: Vec<Value> = status
                .get("tools")
                .filter(|tools| !tools.is_null())
                .cloned()
                .into_iter()
                .collect();
            shown.extend(list(&status, "distributions"));
            for status in &shown {
                let name = word(status, "rosdistro");
                let commit = word(status, "built_from_commit");
                if status.get("enabled").and_then(Value::as_bool) == Some(false) {
                    println!(
                        "{name}: switched off, so nothing is taken in or built{}",
                        if commit.is_empty() {
                            String::new()
                        } else {
                            format!("; last built from rosdistro commit {commit}")
                        }
                    );
                } else {
                    println!(
                        "{name}: building from rosdistro commit {}",
                        if commit.is_empty() {
                            "(none taken in yet)"
                        } else {
                            &commit
                        }
                    );
                }
                if let Some(intake) = status.get("intake").filter(|intake| !intake.is_null()) {
                    let message = word(intake, "message");
                    println!(
                        "last looked at commit {}: {}{}",
                        word(intake, "commit"),
                        word(intake, "state"),
                        if message.is_empty() {
                            String::new()
                        } else {
                            format!(" ({message})")
                        }
                    );
                    for problem in list(intake, "problems") {
                        println!(
                            "  PROBLEM: {} {}: {}",
                            word(&problem, "repository"),
                            word(&problem, "package"),
                            word(&problem, "message")
                        );
                    }
                    for moved in list(intake, "moved_tags") {
                        println!(
                            "  MOVED TAG: {} {}: archived as {}, now {}",
                            word(&moved, "repository"),
                            word(&moved, "version"),
                            word(&moved, "archived_commit"),
                            word(&moved, "commit_now")
                        );
                    }
                }
                for target in list(status, "targets") {
                    let counted = |name: &str| {
                        let counts = target
                            .get(name)
                            .and_then(Value::as_object)
                            .unwrap_or_default();
                        let total: i64 = counts.iter().filter_map(|(_, n)| n.as_i64()).sum();
                        let each: Vec<String> = counts
                            .iter()
                            .map(|(state, n)| format!("{} {state}", n.as_i64().unwrap_or(0)))
                            .collect();
                        (total, each.join(", "))
                    };
                    let packages = list(&target, "packages");
                    let (total, each) = counted("counts");
                    // A target of the tools holds tools, and a
                    // distribution's its packages.
                    let (tools, each_tool) = counted("tool_counts");
                    match (total, tools) {
                        (0, 1..) => {
                            println!("{}: {tools} tools: {each_tool}", word(&target, "name"))
                        }
                        _ => println!("{}: {total} packages: {each}", word(&target, "name")),
                    }
                    if let Some(testing) = target.get("testing") {
                        println!(
                            "  testing: {}{}",
                            match word(testing, "status").as_str() {
                                "" => "not looked at yet".to_string(),
                                status => status.to_string(),
                            },
                            match word(testing, "promoted_at").as_str() {
                                "" => String::new(),
                                at => format!("; last promoted {at}"),
                            }
                        );
                    }
                    for package in packages {
                        let state = word(&package, "state");
                        if state == "up_to_date" && !all {
                            continue;
                        }
                        let tool = package.get("tool").and_then(Value::as_bool) == Some(true);
                        println!(
                            "  {:<10} {:<36} {}-{} job {} {}",
                            state,
                            match tool {
                                true => format!("{} (tool)", word(&package, "package")),
                                false => word(&package, "package"),
                            },
                            word(&package, "version"),
                            package.get("revision").and_then(Value::as_i64).unwrap_or(0),
                            package
                                .get("job_id")
                                .and_then(Value::as_i64)
                                .map_or("-".to_string(), |id| id.to_string()),
                            word(&package, "message")
                        );
                    }
                }
            }
            Ok(ExitCode::SUCCESS)
        }
        "create-repository" => {
            let (options, positional) = parse_args(args, &[])?;
            only_options(
                &options,
                &[
                    "name",
                    "format",
                    "version-suffix",
                    "architectures",
                    "source-arch",
                    "suite",
                    "served-as",
                    "release",
                ],
            )?;
            if !positional.is_empty() {
                return Err(format!("unexpected argument {:?}", positional[0]));
            }
            let mut body = vec![
                ("name", Value::from(option(&options, "name")?)),
                ("format", Value::from(option(&options, "format")?)),
                (
                    "version_suffix",
                    Value::from(option(&options, "version-suffix")?),
                ),
                (
                    "architectures",
                    Value::strings(option(&options, "architectures")?.split(',')),
                ),
                ("source_arch", Value::from(option(&options, "source-arch")?)),
            ];
            if let Ok(served_as) = option(&options, "served-as") {
                body.push(("served_as", Value::from(served_as)));
            }
            if let Ok(release) = option(&options, "release") {
                body.push(("release", Value::from(release)));
            }
            if let Ok(suite) = option(&options, "suite") {
                body.push(("suite", Value::from(suite)));
            }
            admin.json("POST", "/admin/v1/repositories", Some(&Value::object(body)))?;
            Ok(ExitCode::SUCCESS)
        }
        "repository" | "repository-key" => {
            let (options, positional) = parse_args(args, &[])?;
            only_options(
                &options,
                if command == "repository" {
                    &["stage"]
                } else {
                    &[]
                },
            )?;
            let name = positional.first().ok_or("a repository name is required")?;
            let stage = match option(&options, "stage") {
                Ok(stage) => format!("/stages/{}", ci_http::percent_encode(stage)),
                Err(_) => String::new(),
            };
            let status = admin.json(
                "GET",
                &format!(
                    "/admin/v1/repositories/{}{stage}",
                    ci_http::percent_encode(name)
                ),
                None,
            )?;
            if command == "repository" {
                print!("{}", status.to_json_pretty());
            } else {
                print!(
                    "{}",
                    status
                        .get("public_key")
                        .and_then(Value::as_str)
                        .ok_or("the coordinator has no signing key")?
                );
            }
            Ok(ExitCode::SUCCESS)
        }
        "next-revision" => {
            let (options, positional) = parse_args(args, &[])?;
            only_options(&options, &["repository", "package", "version"])?;
            if !positional.is_empty() {
                return Err(format!("unexpected argument {:?}", positional[0]));
            }
            let reply = admin.json(
                "POST",
                &format!(
                    "/admin/v1/repositories/{}/revisions",
                    ci_http::percent_encode(option(&options, "repository")?)
                ),
                Some(&Value::object([
                    ("package", Value::from(option(&options, "package")?)),
                    ("version", Value::from(option(&options, "version")?)),
                ])),
            )?;
            println!(
                "{}",
                reply
                    .get("revision")
                    .and_then(Value::as_i64)
                    .ok_or("the reply held no revision")?
            );
            Ok(ExitCode::SUCCESS)
        }
        "publish" => {
            let (options, positional) = parse_args(args, &[])?;
            only_options(
                &options,
                &[
                    "repository",
                    "job",
                    "package",
                    "version",
                    "revision",
                    "name",
                    "built-against",
                ],
            )?;
            if !positional.is_empty() {
                return Err(format!("unexpected argument {:?}", positional[0]));
            }
            let number = |name: &str| -> Result<i64, String> {
                option(&options, name)?
                    .parse()
                    .map_err(|_| format!("--{name} needs a whole number"))
            };
            // A name may come with the version its package carries, as
            // <name>=<version>: then every name has to.
            let given: Vec<(&str, Option<&str>)> = options
                .iter()
                .filter(|(name, _)| name == "name")
                .map(|(_, value)| match value.split_once('=') {
                    Some((name, version)) => (name, Some(version)),
                    None => (value.as_str(), None),
                })
                .collect();
            let mut body = vec![
                ("job_id", Value::Int(number("job")?)),
                ("package", Value::from(option(&options, "package")?)),
                ("version", Value::from(option(&options, "version")?)),
                ("revision", Value::Int(number("revision")?)),
                ("names", Value::strings(given.iter().map(|(name, _)| *name))),
            ];
            if given.iter().any(|(_, version)| version.is_some()) {
                let mut versions = Vec::new();
                for (name, version) in &given {
                    let version = version.ok_or_else(|| {
                        format!("--name {name} has no version, and another name has one")
                    })?;
                    versions.push((*name, Value::from(version)));
                }
                body.push(("versions", Value::object(versions)));
            }
            let against: Vec<&str> = options
                .iter()
                .filter(|(name, _)| name == "built-against")
                .map(|(_, value)| value.as_str())
                .collect();
            if !against.is_empty() {
                let mut builds = Vec::new();
                for build in against.iter().filter(|build| **build != "none") {
                    let (package, build) = build
                        .split_once('=')
                        .ok_or("--built-against needs <package>=<version>-<n>, or none")?;
                    builds.push((package, Value::from(build)));
                }
                if builds.len() != against.len() && against.len() != 1 {
                    return Err("--built-against none stands alone".to_string());
                }
                body.push(("built_against", Value::object(builds)));
            }
            let reply = admin.json(
                "POST",
                &format!(
                    "/admin/v1/repositories/{}/publish",
                    ci_http::percent_encode(option(&options, "repository")?)
                ),
                Some(&Value::object(body)),
            )?;
            for file in reply
                .get("files")
                .and_then(Value::as_array)
                .unwrap_or_default()
            {
                println!("{}", file.as_str().unwrap_or_default());
            }
            Ok(ExitCode::SUCCESS)
        }
        "promote" => {
            let (options, positional) = parse_args(args, &["yes", "all"])?;
            only_options(&options, &["rosdistro", "to", "yes", "all"])?;
            if !positional.is_empty() {
                return Err(format!("unexpected argument {:?}", positional[0]));
            }
            let has = |flag: &str| options.iter().any(|(name, _)| name == flag);
            let to = match option(&options, "to") {
                Ok(text) => Value::Int(
                    text.parse()
                        .map_err(|_| "--to needs the number of a record".to_string())?,
                ),
                Err(_) => Value::Null,
            };
            let mut asked = vec![("to", to.clone())];
            if let Ok(rosdistro) = option(&options, "rosdistro") {
                asked.push(("rosdistro", Value::from(rosdistro)));
            }
            let shown = admin.json(
                "POST",
                "/admin/v1/promotions",
                Some(&Value::object(asked.clone())),
            )?;
            let list = |value: &Value, name: &str| -> Vec<String> {
                value
                    .get(name)
                    .and_then(Value::as_array)
                    .unwrap_or_default()
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::to_string)
                    .collect()
            };
            let word = |value: &Value, name: &str| {
                value
                    .get(name)
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string()
            };
            match &to {
                Value::Null => println!(
                    "Main of {} would list what testing lists now:",
                    word(&shown, "rosdistro")
                ),
                to => println!(
                    "Main of {} would be set back to record {}:",
                    word(&shown, "rosdistro"),
                    to.to_json()
                ),
            }
            for target in shown
                .get("targets")
                .and_then(Value::as_array)
                .unwrap_or_default()
            {
                let kinds = [
                    ("added", list(target, "added")),
                    ("updated", list(target, "updated")),
                    ("removed", list(target, "removed")),
                ];
                println!(
                    "{} ({} {}): {} added, {} updated, {} removed",
                    match word(target, "target").as_str() {
                        "" => "no target now".to_string(),
                        name => name.to_string(),
                    },
                    word(target, "repository"),
                    word(target, "arch"),
                    kinds[0].1.len(),
                    kinds[1].1.len(),
                    kinds[2].1.len()
                );
                for (kind, lines) in &kinds {
                    let limit = if has("all") { lines.len() } else { 20 };
                    for line in lines.iter().take(limit) {
                        println!("  {kind:<8} {line}");
                    }
                    if lines.len() > limit {
                        println!(
                            "  {kind:<8} ... and {} more; --all lists them",
                            lines.len() - limit
                        );
                    }
                }
            }
            if shown.get("changes").and_then(Value::as_i64) == Some(0) {
                println!("Nothing would change.");
                return Ok(ExitCode::SUCCESS);
            }
            if !has("yes") {
                print!(
                    "Change main of {} now? Type yes to go on: ",
                    word(&shown, "rosdistro")
                );
                written(io::stdout().flush()).map_err(|e| e.to_string())?;
                let mut answer = String::new();
                io::stdin()
                    .read_line(&mut answer)
                    .map_err(|e| e.to_string())?;
                if answer.trim() != "yes" {
                    println!("Nothing was changed.");
                    return Ok(ExitCode::from(1));
                }
            }
            let done = admin.json(
                "POST",
                "/admin/v1/promotions",
                Some(&Value::object(
                    asked
                        .into_iter()
                        .chain([("mark", Value::from(word(&shown, "mark")))]),
                )),
            )?;
            println!(
                "Main of {} was changed. This is record {}.",
                word(&shown, "rosdistro"),
                done.get("record").and_then(Value::as_i64).unwrap_or(0)
            );
            Ok(ExitCode::SUCCESS)
        }
        "promotions" => {
            let (options, positional) = parse_args(args, &[])?;
            only_options(&options, &["stage"])?;
            if !positional.is_empty() {
                return Err(format!("unexpected argument {:?}", positional[0]));
            }
            let stage = option(&options, "stage").unwrap_or("main");
            let reply = admin.json(
                "GET",
                &format!(
                    "/admin/v1/promotions/stages/{}",
                    ci_http::percent_encode(stage)
                ),
                None,
            )?;
            for record in reply
                .get("promotions")
                .and_then(Value::as_array)
                .unwrap_or_default()
            {
                let word = |name: &str| record.get(name).and_then(Value::as_str).unwrap_or("");
                let number = |name: &str| record.get(name).and_then(Value::as_i64);
                let mut line = format!(
                    "{:>5}  {}  {}  by {}: {}",
                    number("record").unwrap_or(0),
                    word("at"),
                    match (word("kind"), number("set_back_to")) {
                        ("set_back", Some(to)) => format!("set back to {to}"),
                        _ => "promoted".to_string(),
                    },
                    word("admin"),
                    word("summary"),
                );
                if stage == "main" {
                    line.push_str(&match number("builds_no_longer_stored") {
                        Some(0) | None => String::new(),
                        Some(missing) => format!(
                            " ({missing} of its {} builds are no longer stored)",
                            number("builds").unwrap_or(0)
                        ),
                    });
                }
                println!("{line}");
            }
            Ok(ExitCode::SUCCESS)
        }
        "promotion" => {
            let (options, positional) = parse_args(args, &[])?;
            only_options(&options, &[])?;
            let record: i64 = positional
                .first()
                .and_then(|text| text.parse().ok())
                .ok_or("the number of a record is required")?;
            let reply = admin.json("GET", &format!("/admin/v1/promotions/{record}"), None)?;
            print!("{}", reply.to_json_pretty());
            Ok(ExitCode::SUCCESS)
        }
        "hold-testing" | "release-testing" => {
            let (options, positional) = parse_args(args, &[])?;
            let held = command == "hold-testing";
            only_options(&options, if held { &["reason"] } else { &[] })?;
            let target = positional.first().ok_or("a target is required")?;
            admin.json(
                "POST",
                &format!(
                    "/admin/v1/reconciler/targets/{}/hold",
                    ci_http::percent_encode(target)
                ),
                Some(&Value::object([
                    ("held", Value::Bool(held)),
                    (
                        "reason",
                        Value::from(option(&options, "reason").unwrap_or("")),
                    ),
                ])),
            )?;
            Ok(ExitCode::SUCCESS)
        }
        other => Err(format!("unknown command {other:?}; see ci-admin --help")),
    }
}

/// Makes a signing key and writes it to a new private file.
fn generate_signing_key(args: &[String]) -> Result<(), String> {
    let (options, positional) = parse_args(args, &[])?;
    only_options(&options, &["user-id", "output"])?;
    if !positional.is_empty() {
        return Err(format!("unexpected argument {:?}", positional[0]));
    }
    let output = option(&options, "output")?;
    let created = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|e| e.to_string())?
        .as_secs() as u32;
    let key = SigningKey::generate(option(&options, "user-id")?, created)?;
    // Never over an existing file: replacing a key that repositories
    // are signed with would lock their users out.
    let mut open = fs::OpenOptions::new();
    open.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        open.mode(0o600);
    }
    let mut file = open
        .open(output)
        .map_err(|e| format!("cannot create {output}: {e}"))?;
    file.write_all(key.to_file_text().as_bytes())
        .and_then(|()| file.sync_all())
        .map_err(|e| format!("cannot write {output}: {e}"))?;
    println!("{}", key.fingerprint_hex());
    Ok(())
}

/// Packs a directory into a tar archive for use as a build context.
/// Files are added in name order with fixed timestamps, so the archive,
/// and therefore its hash, depends only on the directory's contents.
fn pack_context(directory: &std::path::Path, output: &std::path::Path) -> Result<(), String> {
    if !directory.is_dir() {
        return Err(format!("{} is not a directory", directory.display()));
    }
    let file =
        fs::File::create(output).map_err(|e| format!("cannot create {}: {e}", output.display()))?;
    let mut builder = ci_tar::Builder::new(io::BufWriter::new(file));
    builder
        .append_tree(directory, "")
        .map_err(|e| format!("packing {}: {e}", directory.display()))?;
    builder
        .finish()
        .map_err(|e| e.to_string())?
        .flush()
        .map_err(|e| e.to_string())
}

/// Follows a job until it finishes, printing its log as it grows.
fn wait(admin: &Admin, id: i64) -> Result<ExitCode, String> {
    let mut shown = 0u64;
    let mut attempt = 0i64;
    loop {
        let status = admin.json("GET", &format!("/admin/v1/jobs/{id}"), None)?;
        let current = status.get("attempt").and_then(Value::as_i64).unwrap_or(0);
        if current != attempt {
            if attempt != 0 {
                eprintln!("job {id}: attempt {attempt} did not finish; starting attempt {current}");
            }
            // A new attempt has a new log.
            attempt = current;
            shown = 0;
        }
        if status.get("log_bytes").and_then(Value::as_u64).unwrap_or(0) > shown {
            shown = admin.print_log(id, shown)?;
        }
        if status.get("state").and_then(Value::as_str) == Some("finished") {
            let outcome = status
                .get("outcome")
                .and_then(Value::as_str)
                .unwrap_or("unknown");
            let message = status.get("message").and_then(Value::as_str).unwrap_or("");
            eprintln!(
                "job {id}: {outcome}{}",
                if message.is_empty() {
                    String::new()
                } else {
                    format!(" ({message})")
                }
            );
            return Ok(match outcome {
                "success" => ExitCode::SUCCESS,
                "infrastructure_failure" => ExitCode::from(2),
                _ => ExitCode::from(1),
            });
        }
        thread::sleep(Duration::from_secs(1));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn strings(args: &[&str]) -> Vec<String> {
        args.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn argument_parsing() {
        let (options, positional) = parse_args(
            &strings(&["12", "--pool", "release", "--wait", "out/x.txt"]),
            &["wait"],
        )
        .unwrap();
        assert_eq!(positional, ["12", "out/x.txt"]);
        assert_eq!(option(&options, "pool").unwrap(), "release");
        assert!(options.iter().any(|(n, _)| n == "wait"));
        assert!(option(&options, "os").is_err());
        assert!(parse_args(&strings(&["--pool"]), &[]).is_err());
        assert!(only_options(&options, &["pool", "wait"]).is_ok());
        assert!(only_options(&options, &["pool"]).is_err());
    }

    #[test]
    fn packing_a_context_depends_only_on_contents() {
        let base = std::env::temp_dir().join(format!("ci_admin_pack_{}", std::process::id()));
        let _ = fs::remove_dir_all(&base);
        let make = |name: &str, order: &[(&str, &str)]| {
            let dir = base.join(name);
            for (path, contents) in order {
                let file = dir.join(path);
                fs::create_dir_all(file.parent().unwrap()).unwrap();
                fs::write(file, contents).unwrap();
            }
            let out = base.join(format!("{name}.tar"));
            pack_context(&dir, &out).unwrap();
            fs::read(out).unwrap()
        };
        // The same files, created in a different order, at different times.
        let first = make(
            "one",
            &[("Dockerfile", "FROM x\n"), ("scripts/run.sh", "echo\n")],
        );
        std::thread::sleep(Duration::from_millis(1100));
        let second = make(
            "two",
            &[("scripts/run.sh", "echo\n"), ("Dockerfile", "FROM x\n")],
        );
        assert_eq!(first, second);
        let changed = make(
            "three",
            &[("Dockerfile", "FROM y\n"), ("scripts/run.sh", "echo\n")],
        );
        assert_ne!(first, changed);
        assert!(pack_context(&base.join("missing"), &base.join("x.tar")).is_err());
        fs::remove_dir_all(&base).unwrap();
    }

    #[test]
    fn job_ids() {
        assert_eq!(job_id(&strings(&["42"])).unwrap(), 42);
        for bad in [&[][..], &["x"], &["0"], &["-3"], &["1.5"]] {
            assert!(job_id(&strings(bad)).is_err(), "{bad:?}");
        }
    }
}
