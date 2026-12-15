// Copyright 2026 The ros2ci authors
// SPDX-License-Identifier: Apache-2.0

//! The coordinator's database: its connections, the schema, and every
//! query.
//!
//! All state lives here. The coordinator process keeps nothing in memory
//! that it could not read back, so a restart loses nothing.

use std::cell::Cell;
use std::collections::BTreeMap;
use std::ops::Sub;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Condvar, Mutex};
use std::time::{Duration, Instant};

use ci_postgres::{Config, Connection, Error, Param, Row};
use ci_protocol::Outcome;

use crate::repo::{Format, Planned, Repository, Stage, Stored};

/// The advisory lock that marks the one active coordinator. The number is
/// arbitrary; it only has to be the same in every coordinator.
const COORDINATOR_LOCK: i64 = 0x726f_7332_6369;

/// How often a new session looks for another coordinator's sessions
/// before it gives up, and how long it waits between looks.
const OTHER_HOLDER_LOOKS: u32 = 5;
const OTHER_HOLDER_WAIT: Duration = Duration::from_millis(100);

/// Schema changes, in order. Each runs once, in its own transaction, and
/// they only ever move forward: a released migration is never edited.
const MIGRATIONS: &[&str] = &[
    // 1: workers, jobs and artifacts.
    "CREATE TABLE worker_tokens (
        id bigserial PRIMARY KEY,
        name text NOT NULL,
        pool text NOT NULL,
        token_hash text NOT NULL UNIQUE,
        revoked boolean NOT NULL DEFAULT false,
        created_at timestamptz NOT NULL DEFAULT now()
    );
    CREATE TABLE workers (
        id bigserial PRIMARY KEY,
        token_id bigint NOT NULL REFERENCES worker_tokens (id),
        session_hash text NOT NULL UNIQUE,
        pool text NOT NULL,
        os text NOT NULL,
        arch text NOT NULL,
        registered_at timestamptz NOT NULL DEFAULT now(),
        last_seen_at timestamptz NOT NULL DEFAULT now()
    );
    CREATE TABLE jobs (
        id bigserial PRIMARY KEY,
        pool text NOT NULL,
        os text NOT NULL,
        arch text NOT NULL,
        description text NOT NULL,
        state text NOT NULL DEFAULT 'queued'
            CHECK (state IN ('queued', 'running', 'finished')),
        outcome text,
        exit_code bigint,
        message text NOT NULL DEFAULT '',
        image_id text NOT NULL DEFAULT '',
        attempt bigint NOT NULL DEFAULT 0,
        infrastructure_failures bigint NOT NULL DEFAULT 0,
        worker_id bigint REFERENCES workers (id),
        lease_expires_at timestamptz,
        not_before timestamptz NOT NULL DEFAULT now(),
        cancel_requested boolean NOT NULL DEFAULT false,
        log_bytes bigint NOT NULL DEFAULT 0,
        created_at timestamptz NOT NULL DEFAULT now(),
        started_at timestamptz,
        finished_at timestamptz
    );
    CREATE INDEX jobs_queue ON jobs (pool, os, arch, id) WHERE state = 'queued';
    CREATE INDEX jobs_running ON jobs (lease_expires_at) WHERE state = 'running';
    CREATE TABLE artifacts (
        job_id bigint NOT NULL REFERENCES jobs (id),
        attempt bigint NOT NULL,
        path text NOT NULL,
        size bigint NOT NULL,
        sha256 text NOT NULL,
        PRIMARY KEY (job_id, attempt, path)
    );",
    // 2: tokens for the admin API.
    "CREATE TABLE admin_tokens (
        id bigserial PRIMARY KEY,
        name text NOT NULL,
        token_hash text NOT NULL UNIQUE,
        revoked boolean NOT NULL DEFAULT false,
        created_at timestamptz NOT NULL DEFAULT now()
    );",
    // 3: files stored on the coordinator for jobs to read.
    "CREATE TABLE stored_files (
        name text PRIMARY KEY,
        size bigint NOT NULL,
        sha256 text NOT NULL,
        updated_at timestamptz NOT NULL DEFAULT now()
    );",
    // 4: workers that have been asked to stop once they are idle.
    "ALTER TABLE workers ADD COLUMN draining boolean NOT NULL DEFAULT false;",
    // 5: package repositories. A build is one package for one
    // architecture; publishing it again replaces its files.
    "CREATE TABLE repositories (
        name text PRIMARY KEY,
        format text NOT NULL CHECK (format IN ('apt', 'rpm')),
        suite text NOT NULL,
        version_suffix text NOT NULL,
        architectures text NOT NULL,
        source_arch text NOT NULL,
        created_at timestamptz NOT NULL DEFAULT now()
    );
    CREATE TABLE repository_revisions (
        repository text NOT NULL REFERENCES repositories (name),
        package text NOT NULL,
        version text NOT NULL,
        revision bigint NOT NULL,
        PRIMARY KEY (repository, package, version)
    );
    CREATE TABLE repository_builds (
        repository text NOT NULL REFERENCES repositories (name),
        package text NOT NULL,
        arch text NOT NULL,
        version text NOT NULL,
        revision bigint NOT NULL,
        job_id bigint NOT NULL REFERENCES jobs (id),
        attempt bigint NOT NULL,
        published_at timestamptz NOT NULL DEFAULT now(),
        PRIMARY KEY (repository, package, arch)
    );
    CREATE TABLE repository_files (
        repository text NOT NULL REFERENCES repositories (name),
        package text NOT NULL,
        arch text NOT NULL,
        path text NOT NULL,
        section text NOT NULL,
        size bigint NOT NULL,
        sha256 text NOT NULL,
        metadata text NOT NULL,
        PRIMARY KEY (repository, path)
    );",
    // 6: the source archive. One entry per version of a repository in a
    // ROS distribution, never replaced.
    "CREATE TABLE source_archive (
        rosdistro text NOT NULL,
        repository text NOT NULL,
        version text NOT NULL,
        commit_id text NOT NULL,
        sha256 text NOT NULL,
        record text NOT NULL,
        job_id bigint NOT NULL REFERENCES jobs (id),
        attempt bigint NOT NULL,
        archived_at timestamptz NOT NULL DEFAULT now(),
        PRIMARY KEY (rosdistro, repository, version)
    );
    CREATE INDEX source_archive_sha256 ON source_archive (sha256);",
    // 7: the reconciler. Its settings, each rosdistro commit it took in,
    // and the last build of each package for each target.
    "CREATE TABLE reconciler (
        id bigint PRIMARY KEY CHECK (id = 1),
        config text NOT NULL,
        polled_at timestamptz,
        intake_asked boolean NOT NULL DEFAULT false
    );
    CREATE TABLE intakes (
        id bigserial PRIMARY KEY,
        commit_id text NOT NULL,
        state text NOT NULL CHECK (state IN ('checking', 'archiving', 'done', 'failed')),
        check_job bigint NOT NULL REFERENCES jobs (id),
        detail text NOT NULL DEFAULT '{}',
        created_at timestamptz NOT NULL DEFAULT now(),
        finished_at timestamptz
    );
    CREATE TABLE package_builds (
        target text NOT NULL,
        package text NOT NULL,
        state text NOT NULL,
        status text NOT NULL,
        inputs text NOT NULL,
        version text NOT NULL,
        revision bigint NOT NULL,
        job_id bigint REFERENCES jobs (id),
        attempts bigint NOT NULL DEFAULT 0,
        next_retry_at timestamptz,
        message text NOT NULL DEFAULT '',
        updated_at timestamptz NOT NULL DEFAULT now(),
        PRIMARY KEY (target, package)
    );",
    // 8: a repository's index is written after its contents change, not
    // as part of the change, so that many builds can be published before
    // it is written once. Until then the repository is marked, and the
    // files the change replaced wait here to be removed.
    "ALTER TABLE repositories ADD COLUMN index_stale boolean NOT NULL DEFAULT false;
    CREATE TABLE repository_garbage (
        repository text NOT NULL REFERENCES repositories (name),
        path text NOT NULL,
        PRIMARY KEY (repository, path)
    );
    CREATE INDEX repository_files_build ON repository_files (repository, package, arch);",
    // 9: repository stages. A repository now stores every build that a
    // stage lists, or that a kept record of main does, and each of its
    // three stages lists one build for each package and architecture.
    // What a repository held before becomes its building stage. Every
    // stage starts with its index to be written. Then the record of
    // each promotion, and what the reconciler knows of each target's
    // testing stage.
    "CREATE TABLE repository_stages (
        repository text NOT NULL REFERENCES repositories (name),
        stage text NOT NULL CHECK (stage IN ('building', 'testing', 'main')),
        index_stale boolean NOT NULL DEFAULT true,
        PRIMARY KEY (repository, stage)
    );
    INSERT INTO repository_stages (repository, stage)
        SELECT name, stage FROM repositories
        CROSS JOIN (VALUES ('building'), ('testing'), ('main')) AS stages (stage);
    ALTER TABLE repositories DROP COLUMN index_stale;
    ALTER TABLE repository_builds DROP CONSTRAINT repository_builds_pkey;
    ALTER TABLE repository_builds ADD PRIMARY KEY (repository, package, arch, version, revision);
    ALTER TABLE repository_builds ADD COLUMN built_against text;
    CREATE TABLE repository_stage_builds (
        repository text NOT NULL,
        stage text NOT NULL,
        package text NOT NULL,
        arch text NOT NULL,
        version text NOT NULL,
        revision bigint NOT NULL,
        listed_at timestamptz NOT NULL DEFAULT now(),
        PRIMARY KEY (repository, stage, package, arch),
        FOREIGN KEY (repository, stage) REFERENCES repository_stages (repository, stage),
        FOREIGN KEY (repository, package, arch, version, revision)
            REFERENCES repository_builds (repository, package, arch, version, revision)
    );
    CREATE INDEX repository_stage_builds_build
        ON repository_stage_builds (repository, package, arch, version, revision);
    INSERT INTO repository_stage_builds
            (repository, stage, package, arch, version, revision, listed_at)
        SELECT repository, 'building', package, arch, version, revision, published_at
        FROM repository_builds;
    ALTER TABLE repository_files ADD COLUMN version text;
    ALTER TABLE repository_files ADD COLUMN revision bigint;
    UPDATE repository_files f SET version = b.version, revision = b.revision
        FROM repository_builds b
        WHERE b.repository = f.repository AND b.package = f.package AND b.arch = f.arch;
    INSERT INTO repository_garbage (repository, path)
        SELECT repository, path FROM repository_files WHERE version IS NULL
        ON CONFLICT DO NOTHING;
    DELETE FROM repository_files WHERE version IS NULL;
    ALTER TABLE repository_files ALTER COLUMN version SET NOT NULL;
    ALTER TABLE repository_files ALTER COLUMN revision SET NOT NULL;
    DROP INDEX repository_files_build;
    CREATE INDEX repository_files_build
        ON repository_files (repository, package, arch, version, revision);
    CREATE TABLE promotions (
        id bigserial PRIMARY KEY,
        rosdistro text NOT NULL,
        stage text NOT NULL CHECK (stage IN ('testing', 'main')),
        kind text NOT NULL CHECK (kind IN ('promote', 'set_back')),
        admin text NOT NULL,
        set_back_to bigint REFERENCES promotions (id),
        summary text NOT NULL,
        created_at timestamptz NOT NULL DEFAULT now()
    );
    CREATE TABLE promotion_builds (
        promotion bigint NOT NULL REFERENCES promotions (id),
        repository text NOT NULL,
        package text NOT NULL,
        arch text NOT NULL,
        version text NOT NULL,
        revision bigint NOT NULL,
        PRIMARY KEY (promotion, repository, package, arch)
    );
    CREATE INDEX promotion_builds_build
        ON promotion_builds (repository, package, arch, version, revision);
    CREATE TABLE target_stages (
        target text PRIMARY KEY,
        held boolean NOT NULL DEFAULT false,
        held_by text NOT NULL DEFAULT '',
        hold_reason text NOT NULL DEFAULT '',
        status text NOT NULL DEFAULT '',
        promoted_at timestamptz
    );",
    // 10: publishing outward. Every change to a job is counted, so that
    // the publisher can tell which jobs it has yet to publish and can
    // never miss one; a trigger does the counting, so that no statement
    // that changes a job can forget to. What the publisher itself writes
    // to a job is not counted. A job also keeps a short summary
    // of its description, because the description itself is too large to
    // read for every job in a list. A stored file can be marked private:
    // the log of a job that reads one is not published.
    "ALTER TABLE jobs ADD COLUMN summary text NOT NULL DEFAULT '';
    ALTER TABLE jobs ADD COLUMN change bigint NOT NULL DEFAULT 1;
    ALTER TABLE jobs ADD COLUMN published_change bigint NOT NULL DEFAULT 0;
    ALTER TABLE jobs ADD COLUMN published_attempt bigint NOT NULL DEFAULT 0;
    ALTER TABLE jobs ADD COLUMN published_log_bytes bigint NOT NULL DEFAULT 0;
    CREATE FUNCTION jobs_count_change() RETURNS trigger LANGUAGE plpgsql AS $f$
    BEGIN
        IF NEW.published_change = OLD.published_change AND NEW.summary = OLD.summary THEN
            NEW.change := OLD.change + 1;
        END IF;
        RETURN NEW;
    END $f$;
    CREATE TRIGGER jobs_count_change BEFORE UPDATE ON jobs
        FOR EACH ROW EXECUTE FUNCTION jobs_count_change();
    CREATE INDEX jobs_unpublished ON jobs (id)
        WHERE change > published_change AND (state <> 'queued' OR attempt > 0);
    CREATE INDEX jobs_finished ON jobs (finished_at DESC) WHERE state = 'finished';
    CREATE TABLE publisher (
        id bigint PRIMARY KEY CHECK (id = 1),
        destination text NOT NULL
    );
    ALTER TABLE stored_files ADD COLUMN private boolean NOT NULL DEFAULT false;",
    // 11: health. A worker says how its machine is doing, and says who
    // it is when it registers, so that the registration it had before a
    // restart can be told from a worker that has gone missing. The
    // coordinator keeps about a day of samples of the whole system.
    "ALTER TABLE workers ADD COLUMN identity text NOT NULL DEFAULT '';
    ALTER TABLE workers ADD COLUMN replaced boolean NOT NULL DEFAULT false;
    ALTER TABLE workers ADD COLUMN health text;
    ALTER TABLE workers ADD COLUMN health_at timestamptz;
    CREATE TABLE health_samples (
        at timestamptz PRIMARY KEY,
        sample text NOT NULL
    );",
    // 12: alerts and longer history. The problems that stand are kept,
    // with the messages about them that have yet to reach a webhook, so
    // that a restart neither loses a message nor repeats one. Each
    // worker's machine gets a day of samples, and the system and each
    // machine get a summary of each hour. Times are seconds since 1970.
    "CREATE TABLE problems (
        key text PRIMARY KEY,
        about text NOT NULL,
        worker_id bigint,
        text text NOT NULL,
        first_seen bigint NOT NULL,
        last_seen bigint NOT NULL,
        announced_at bigint,
        reminded_at bigint
    );
    CREATE TABLE alert_messages (
        id bigserial PRIMARY KEY,
        webhook text NOT NULL,
        body text NOT NULL,
        created_at bigint NOT NULL,
        next_try_at bigint NOT NULL,
        tries bigint NOT NULL DEFAULT 0,
        error text NOT NULL DEFAULT ''
    );
    CREATE TABLE health_hours (
        hour bigint PRIMARY KEY,
        sample text NOT NULL
    );
    CREATE TABLE machine_samples (
        machine text NOT NULL,
        at bigint NOT NULL,
        sample text NOT NULL,
        PRIMARY KEY (machine, at)
    );
    CREATE INDEX machine_samples_at ON machine_samples (at);
    CREATE TABLE machine_hours (
        machine text NOT NULL,
        hour bigint NOT NULL,
        sample text NOT NULL,
        PRIMARY KEY (machine, hour)
    );",
    // 13: control. A token of the admin API has a class, which decides
    // what it may do, and a submitter's token names the templates and
    // pools it may start jobs in. A job remembers who asked for it and
    // from what. A pool can be paused, a worker disconnected, and every
    // call that changes something is recorded.
    "ALTER TABLE admin_tokens ADD COLUMN class text NOT NULL DEFAULT 'admin';
    ALTER TABLE admin_tokens ADD COLUMN pools text NOT NULL DEFAULT '';
    ALTER TABLE admin_tokens ADD COLUMN templates text NOT NULL DEFAULT '';
    ALTER TABLE jobs ADD COLUMN submitted_by bigint;
    ALTER TABLE jobs ADD COLUMN template text NOT NULL DEFAULT '';
    ALTER TABLE jobs ADD COLUMN rerun_of bigint;
    ALTER TABLE jobs ADD COLUMN by_reconciler boolean NOT NULL DEFAULT false;
    ALTER TABLE workers ADD COLUMN disconnected boolean NOT NULL DEFAULT false;
    CREATE TABLE job_templates (
        name text PRIMARY KEY,
        document text NOT NULL,
        updated_at timestamptz NOT NULL DEFAULT now()
    );
    CREATE TABLE paused_pools (
        pool text PRIMARY KEY,
        paused_by text NOT NULL,
        paused_at timestamptz NOT NULL DEFAULT now()
    );
    CREATE TABLE admin_calls (
        id bigserial PRIMARY KEY,
        at timestamptz NOT NULL DEFAULT now(),
        token_id bigint NOT NULL,
        token_name text NOT NULL,
        class text NOT NULL,
        method text NOT NULL,
        path text NOT NULL,
        status bigint NOT NULL
    );",
    // 14: what a call of the admin API did, in words, for the site.
    "ALTER TABLE admin_calls ADD COLUMN action text NOT NULL DEFAULT '';",
    // 15: repositories in the store. Whether the store's copy of a
    // stage is what is on disk, every object of each stage that the
    // store holds, and the store they were put in.
    "ALTER TABLE repository_stages ADD COLUMN stored boolean NOT NULL DEFAULT false;
    CREATE TABLE repository_objects (
        repository text NOT NULL REFERENCES repositories (name),
        stage text NOT NULL,
        path text NOT NULL,
        sha256 text NOT NULL,
        package boolean NOT NULL,
        unlisted_at timestamptz,
        PRIMARY KEY (repository, stage, path)
    );
    CREATE TABLE repository_store (url text NOT NULL);",
    // 16: the documentation of each package: which build it is from,
    // and what the store it is published to holds of it.
    "CREATE TABLE package_docs (
        rosdistro text NOT NULL,
        package text NOT NULL,
        version text NOT NULL,
        job_id bigint NOT NULL,
        files bigint NOT NULL,
        bytes bigint NOT NULL,
        taken_at timestamptz NOT NULL DEFAULT now(),
        stored boolean NOT NULL DEFAULT false,
        stored_files text NOT NULL DEFAULT '',
        PRIMARY KEY (rosdistro, package)
    );
    CREATE TABLE docs_store (url text NOT NULL);",
    // 17: the job that built each tool package. A tool package is built
    // once and published for every target, so the targets share its job.
    "CREATE TABLE tool_jobs (
        build text PRIMARY KEY,
        job_id bigint NOT NULL
    );",
    // 18: an intake is of the rosdistro's releases or of its tools. The
    // tools of a commit are taken in first, by themselves, because the
    // release check runs with tools that are built from them.
    "ALTER TABLE intakes ADD COLUMN kind text NOT NULL DEFAULT 'releases'
        CHECK (kind IN ('releases', 'tools'));",
    // 19: several distributions. The reconciler has settings for each
    // distribution, by its name, and an intake is of one distribution.
    // What there was belongs to the one distribution there was.
    "ALTER TABLE reconciler ADD COLUMN rosdistro text;
    UPDATE reconciler SET rosdistro = config::jsonb ->> 'rosdistro';
    ALTER TABLE reconciler DROP COLUMN id;
    ALTER TABLE reconciler ADD PRIMARY KEY (rosdistro);
    ALTER TABLE intakes ADD COLUMN rosdistro text NOT NULL DEFAULT '';
    UPDATE intakes SET rosdistro = (SELECT rosdistro FROM reconciler LIMIT 1)
        WHERE EXISTS (SELECT 1 FROM reconciler);
    CREATE INDEX intakes_of ON intakes (rosdistro, kind, id);",
    // 20: a record of a build says whether it is of a tool. A tool is
    // part of the build system and not a package of the distribution,
    // though it is built for the distribution's targets and listed in
    // its repositories. What there was is a tool when a tools intake
    // that was taken in names it.
    "ALTER TABLE package_builds ADD COLUMN tool boolean NOT NULL DEFAULT false;
    UPDATE package_builds SET tool = true WHERE package IN (
        SELECT named ->> 'name'
        FROM intakes, jsonb_array_elements(
            CASE WHEN kind = 'tools' AND state = 'done' AND detail LIKE '{%'
                 THEN coalesce(detail::jsonb -> 'tools', '[]')
                      || coalesce(detail::jsonb -> 'binaries', '[]') END) AS named);", // 21: a repository is shared. It holds the packages of every
    // distribution built for its platform and the tools, as the
    // repositories of the existing build farm do, so a build is filed
    // under whose it is: `rolling.rclcpp`, `tools.rosdep`. The files
    // stay where they are. The tools are no distribution's: they get
    // settings of their own, named `tools`, made from those of the
    // distribution that built them, with a target of their own for each
    // of its targets, and their records, intakes and stages move there.
    "CREATE TEMP TABLE m21_owner AS
        SELECT DISTINCT ON (t ->> 'repository') t ->> 'repository' AS repository, r.rosdistro
        FROM reconciler r, jsonb_array_elements(r.config::jsonb -> 'targets') t
        ORDER BY t ->> 'repository', r.rosdistro;
    CREATE TEMP TABLE m21_tool AS
        SELECT DISTINCT t ->> 'repository' AS repository, b.package
        FROM reconciler r, jsonb_array_elements(r.config::jsonb -> 'targets') t
        JOIN package_builds b ON b.target = t ->> 'name' AND b.tool;
    DO $$
    DECLARE held text; name text;
    BEGIN
        SELECT conname INTO held FROM pg_constraint
            WHERE conrelid = 'repository_stage_builds'::regclass
              AND confrelid = 'repository_builds'::regclass;
        EXECUTE format('ALTER TABLE repository_stage_builds DROP CONSTRAINT %I', held);
        FOREACH name IN ARRAY ARRAY['repository_builds', 'repository_stage_builds',
                'promotion_builds', 'repository_revisions', 'repository_files'] LOOP
            EXECUTE format(
                'UPDATE %I x SET package = CASE WHEN EXISTS (
                         SELECT 1 FROM m21_tool k
                         WHERE k.repository = x.repository AND k.package = x.package)
                     THEN ''tools'' ELSE o.rosdistro END || ''.'' || x.package
                 FROM m21_owner o
                 WHERE o.repository = x.repository AND position(''.'' in x.package) = 0', name);
        END LOOP;
        EXECUTE format(
            'ALTER TABLE repository_stage_builds ADD CONSTRAINT %I
                 FOREIGN KEY (repository, package, arch, version, revision)
                 REFERENCES repository_builds (repository, package, arch, version, revision)',
            held);
    END $$;
    CREATE TEMP TABLE m21_from AS
        SELECT rosdistro, config::jsonb AS config FROM reconciler
        WHERE config::jsonb -> 'tools' IS NOT NULL AND config::jsonb -> 'tools' <> 'null'
        ORDER BY (config::jsonb ->> 'enabled') IS DISTINCT FROM 'false' DESC, rosdistro LIMIT 1;
    INSERT INTO reconciler (rosdistro, config)
        SELECT 'tools', (((config - 'targets') - 'rosdistro') || jsonb_build_object(
            'kind', 'tools',
            'targets', (SELECT jsonb_agg(
                    (((((t - 'names') - 'health_gate') - 'docs') - 'skip_keys') - 'unresolved_keys')
                    || jsonb_build_object('name', 'tools-' || (t ->> 'name')))
                FROM jsonb_array_elements(config -> 'targets') t)))::text
        FROM m21_from;
    INSERT INTO target_stages (target, held, held_by, hold_reason, status, promoted_at)
        SELECT 'tools-' || s.target, s.held, s.held_by, s.hold_reason, s.status, s.promoted_at
        FROM target_stages s
        WHERE s.target IN (SELECT t ->> 'name' FROM m21_from,
                           jsonb_array_elements(config -> 'targets') t);
    UPDATE package_builds SET target = 'tools-' || target
        WHERE tool AND target IN (SELECT t ->> 'name' FROM m21_from,
                                  jsonb_array_elements(config -> 'targets') t);
    DELETE FROM package_builds WHERE tool AND target NOT IN (
        SELECT 'tools-' || (t ->> 'name') FROM m21_from,
               jsonb_array_elements(config -> 'targets') t);
    UPDATE reconciler SET config = (config::jsonb - 'tools')::text WHERE rosdistro <> 'tools';
    UPDATE intakes SET rosdistro = 'tools' WHERE kind = 'tools';
    DROP TABLE m21_owner, m21_tool, m21_from;",
    // 22: several repositories may be served under one name, each for
    // one release of an operating system, as the repositories of the
    // existing build farm are. A repository says the name it is served
    // under, which is its own unless it is given another, and an RPM
    // repository the directory of its release.
    "ALTER TABLE repositories ADD COLUMN served_as text NOT NULL DEFAULT '';
    ALTER TABLE repositories ADD COLUMN release text NOT NULL DEFAULT '';
    UPDATE repositories SET served_as = name;",
    // 23: CI for pull requests. A change is one pull request, or a
    // branch or commit a person named; a run is one test of a set of
    // changes at exact commits, with a job for each platform.
    "CREATE TABLE ci_settings (config text NOT NULL);
    CREATE TABLE ci_changes (
        id bigserial PRIMARY KEY,
        repository text NOT NULL,
        ref text NOT NULL,
        number bigint,
        head text NOT NULL DEFAULT '',
        base text NOT NULL DEFAULT '',
        title text NOT NULL DEFAULT '',
        author text NOT NULL DEFAULT '',
        url text NOT NULL DEFAULT '',
        description text NOT NULL DEFAULT '',
        state text NOT NULL DEFAULT 'open' CHECK (state IN ('open', 'merged', 'closed')),
        created_at timestamptz NOT NULL DEFAULT now(),
        UNIQUE (repository, ref)
    );
    CREATE TABLE ci_runs (
        id bigserial PRIMARY KEY,
        definition text NOT NULL,
        state text NOT NULL DEFAULT 'running'
            CHECK (state IN ('running', 'passed', 'failed', 'cancelled')),
        reason text NOT NULL DEFAULT '',
        requested_by text NOT NULL DEFAULT '',
        requested_by_token bigint,
        rerun_of bigint REFERENCES ci_runs (id),
        created_at timestamptz NOT NULL DEFAULT now(),
        finished_at timestamptz
    );
    CREATE TABLE ci_run_members (
        run_id bigint NOT NULL REFERENCES ci_runs (id),
        change_id bigint NOT NULL REFERENCES ci_changes (id),
        head text NOT NULL,
        PRIMARY KEY (run_id, change_id)
    );
    CREATE INDEX ci_run_members_change ON ci_run_members (change_id, run_id);
    CREATE TABLE ci_run_jobs (
        run_id bigint NOT NULL REFERENCES ci_runs (id),
        platform text NOT NULL,
        job_id bigint NOT NULL REFERENCES jobs (id),
        PRIMARY KEY (run_id, platform)
    );",
    // 24: changes that a forge adapter finds. Such a change is watched:
    // it is run by itself when something happens to it, a while after
    // the last thing that did, and a run says on the forge how it
    // stands for the members it reports on.
    "ALTER TABLE ci_changes ADD COLUMN watched boolean NOT NULL DEFAULT false;
    ALTER TABLE ci_changes ADD COLUMN definition text NOT NULL DEFAULT '';
    ALTER TABLE ci_changes ADD COLUMN draft boolean NOT NULL DEFAULT false;
    ALTER TABLE ci_changes ADD COLUMN dirty boolean NOT NULL DEFAULT false;
    ALTER TABLE ci_changes ADD COLUMN event_at timestamptz;
    ALTER TABLE ci_changes ADD COLUMN blocked text NOT NULL DEFAULT '';
    ALTER TABLE ci_changes ADD COLUMN blocked_reported text NOT NULL DEFAULT '';
    ALTER TABLE ci_changes ADD COLUMN tested text NOT NULL DEFAULT '';
    ALTER TABLE ci_run_members ADD COLUMN reports boolean NOT NULL DEFAULT false;
    ALTER TABLE ci_run_members ADD COLUMN reported text NOT NULL DEFAULT '';
    ALTER TABLE ci_run_members ADD COLUMN report_tried_at timestamptz;
    CREATE TABLE ci_watched (
        repository text PRIMARY KEY,
        polled_at timestamptz,
        trouble text NOT NULL DEFAULT ''
    );",
];

const TIMESTAMP: &str = "'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"'";

pub struct Db {
    config: Config,
    /// What this coordinator's sessions call themselves, so that they
    /// can tell each other from another coordinator's.
    name: String,
    /// At most this many connections are open at once.
    limit: usize,
    pool: Mutex<Pool>,
    /// Signalled when a connection comes back or a place frees up.
    freed: Condvar,
    /// The use every thread together has made of the connections.
    calls: AtomicU64,
    waited_micros: AtomicU64,
    held_micros: AtomicU64,
}

#[derive(Default)]
struct Pool {
    /// Connections nobody is using, the last one used on top.
    idle: Vec<Connection>,
    /// How many connections exist or are being opened, idle or not.
    open: usize,
}

/// A connection out of the pool, or the right to open one. It goes back
/// when this is dropped, unless it broke.
struct Lease<'a> {
    db: &'a Db,
    connection: Option<Connection>,
}

impl Drop for Lease<'_> {
    fn drop(&mut self) {
        let mut pool = self.db.pool.lock().unwrap_or_else(|e| e.into_inner());
        match self.connection.take() {
            Some(connection) if !connection.is_usable() => {
                pool.open -= 1;
                // What broke this one has most likely broken the idle
                // ones too, and each would cost a caller its call.
                pool.open -= pool.idle.len();
                pool.idle.clear();
            }
            // A panic may have left a transaction open.
            Some(connection) if !std::thread::panicking() => pool.idle.push(connection),
            // That, or the connection was never opened.
            _ => pool.open -= 1,
        }
        drop(pool);
        self.db.freed.notify_all();
    }
}

/// How much the database connections were used: how often, how long the
/// callers waited for one, and how long they then kept it.
#[derive(Debug, Clone, Copy, Default)]
pub struct Use {
    pub calls: u64,
    pub waited_micros: u64,
    pub held_micros: u64,
}

impl Sub for Use {
    type Output = Use;

    fn sub(self, earlier: Use) -> Use {
        Use {
            calls: self.calls - earlier.calls,
            waited_micros: self.waited_micros - earlier.waited_micros,
            held_micros: self.held_micros - earlier.held_micros,
        }
    }
}

thread_local! {
    static THREAD_USE: Cell<Use> = const { Cell::new(Use { calls: 0, waited_micros: 0, held_micros: 0 }) };
}

#[derive(Debug, Clone)]
pub struct Worker {
    pub id: i64,
    pub pool: String,
    pub os: String,
    pub arch: String,
    /// An administrator asked this worker to stop once it is idle.
    pub draining: bool,
}

/// A token of the admin API.
#[derive(Debug, Clone)]
pub struct AdminToken {
    pub id: i64,
    pub name: String,
    /// `submitter`, `operator` or `admin`.
    pub class: String,
    /// The pools and templates a submitter may start jobs in; `*` is
    /// all of them.
    pub pools: Vec<String>,
    pub templates: Vec<String>,
    pub revoked: bool,
    pub created_at: String,
}

/// Who asked for a job, and from what.
#[derive(Debug, Clone, Default)]
pub struct JobOrigin {
    /// The token of the admin API that asked for it.
    pub submitted_by: Option<i64>,
    /// The template it was started from, or empty.
    pub template: String,
    /// The job it runs again.
    pub rerun_of: Option<i64>,
    pub by_reconciler: bool,
}

/// What it takes to run a job again.
#[derive(Debug, Clone)]
pub struct JobSource {
    pub pool: String,
    pub os: String,
    pub arch: String,
    pub description: String,
    pub origin: JobOrigin,
}

/// A call of the admin API that was not a plain read.
#[derive(Debug, Clone)]
pub struct AdminCall {
    pub at: String,
    pub token_id: i64,
    pub token_name: String,
    pub class: String,
    pub method: String,
    pub path: String,
    pub status: i64,
    /// What it did, in words; empty when it did nothing.
    pub action: String,
}

/// A worker as the admin API lists it.
#[derive(Debug, Clone)]
pub struct WorkerStatus {
    pub id: i64,
    pub token_id: i64,
    pub token_name: String,
    pub pool: String,
    pub os: String,
    pub arch: String,
    pub registered_at: String,
    pub last_seen_at: String,
    pub draining: bool,
    /// The job it is running, if any.
    pub job_id: Option<i64>,
    /// How long ago it last called, in seconds.
    pub silent_seconds: i64,
    /// The same worker has registered again since: this registration is
    /// over.
    pub replaced: bool,
    /// What it last said about its machine, as JSON, and how long ago.
    pub health: Option<String>,
    pub health_seconds: Option<i64>,
    /// What the worker calls itself, which stays the same when it
    /// starts again. Empty for a worker that does not say.
    pub identity: String,
    /// An operator cut this worker off: it is refused until it is
    /// reconnected.
    pub disconnected: bool,
}

/// A problem that stands, or stood until a moment ago. Times are
/// seconds since 1970.
#[derive(Debug, Clone, PartialEq)]
pub struct ProblemRow {
    pub key: String,
    pub about: String,
    pub worker_id: Option<i64>,
    pub text: String,
    pub first_seen: i64,
    pub last_seen: i64,
    /// When a message said that it appeared, if one has.
    pub announced_at: Option<i64>,
    pub reminded_at: Option<i64>,
}

/// What a look at the problems changes, all at once.
#[derive(Debug, Default, PartialEq)]
pub struct AlertChanges {
    /// Problems seen now: key, about, worker, text.
    pub seen: Vec<(String, String, Option<i64>, String)>,
    /// Problems that are over.
    pub gone: Vec<String>,
    pub announced: Vec<String>,
    pub reminded: Vec<String>,
    /// Messages to send: the webhook and the body.
    pub messages: Vec<(String, String)>,
}

/// A message that has yet to reach its webhook.
#[derive(Debug, Clone)]
pub struct AlertMessage {
    pub id: i64,
    pub webhook: String,
    pub body: String,
    pub created_at: i64,
    pub next_try_at: i64,
    pub tries: i64,
    pub error: String,
}

/// Jobs that wait for one kind of worker.
#[derive(Debug, Clone)]
pub struct Waiting {
    pub pool: String,
    pub os: String,
    pub arch: String,
    pub jobs: i64,
    /// How long the oldest of them has waited, in seconds.
    pub oldest_seconds: i64,
}

/// What PostgreSQL says about itself.
#[derive(Debug, Clone, Copy)]
pub struct DatabaseHealth {
    pub size_bytes: i64,
    pub connections: i64,
    pub max_connections: i64,
}

/// A job as a list of jobs shows it.
#[derive(Debug, Clone)]
pub struct ListedJob {
    pub id: i64,
    pub pool: String,
    pub os: String,
    pub arch: String,
    pub state: String,
    pub outcome: Option<String>,
    pub attempt: i64,
    pub created_at: String,
    pub started_at: Option<String>,
    pub finished_at: Option<String>,
    /// The name of the token of the worker that runs it or ran it last.
    pub worker: Option<String>,
    /// The short summary of its description, as JSON; empty when the
    /// job was queued before summaries were kept and has not run since.
    pub summary: String,
}

/// A job the publisher has yet to publish, or to publish again.
#[derive(Debug, Clone)]
pub struct UnpublishedJob {
    pub status: JobStatus,
    pub worker: Option<String>,
    pub summary: String,
    /// The description, when the job has no summary yet.
    pub description: String,
    /// The count of changes this row was read at.
    pub change: i64,
    /// The attempt whose log was published last, and how much of it.
    pub published_attempt: i64,
    pub published_log_bytes: i64,
}

/// What the publisher did with a job.
#[derive(Debug, Clone)]
pub struct PublishedJob {
    pub id: i64,
    pub change: i64,
    pub attempt: i64,
    pub log_bytes: i64,
    /// A summary to keep, when the job had none.
    pub summary: Option<String>,
}

/// How many jobs there are of each kind a visitor asks about.
#[derive(Debug, Clone, Default)]
pub struct JobCounts {
    pub queued: i64,
    pub running: i64,
    pub finished_last_day: i64,
    /// When the oldest queued job was queued.
    pub oldest_queued_at: Option<String>,
}

#[derive(Debug, Clone)]
pub struct ClaimedJob {
    pub id: i64,
    pub attempt: i64,
    pub description: String,
}

/// The parts of a job row that decide what a worker's call may do.
#[derive(Debug, Clone)]
pub struct JobLock {
    pub state: String,
    pub attempt: i64,
    pub worker_id: Option<i64>,
    pub cancel_requested: bool,
    pub log_bytes: i64,
    pub infrastructure_failures: i64,
}

impl JobLock {
    /// Whether the job is running as this attempt on this worker.
    pub fn held_by(&self, worker_id: i64, attempt: i64) -> bool {
        self.state == "running" && self.attempt == attempt && self.worker_id == Some(worker_id)
    }
}

#[derive(Debug, Clone)]
pub struct Artifact {
    pub path: String,
    pub size: i64,
    pub sha256: String,
}

#[derive(Debug, Clone)]
pub struct JobStatus {
    pub id: i64,
    pub pool: String,
    pub os: String,
    pub arch: String,
    pub state: String,
    pub outcome: Option<String>,
    pub exit_code: Option<i64>,
    pub message: String,
    pub image_id: String,
    pub attempt: i64,
    pub infrastructure_failures: i64,
    pub cancel_requested: bool,
    pub log_bytes: i64,
    pub created_at: String,
    pub started_at: Option<String>,
    pub finished_at: Option<String>,
    pub artifacts: Vec<Artifact>,
    pub origin: JobOrigin,
    /// The name of the token that asked for it.
    pub submitted_by_name: Option<String>,
}

/// The documentation of a package, as rosdoc2 built it with a build.
#[derive(Debug, Clone)]
pub struct PackageDocs {
    pub rosdistro: String,
    pub package: String,
    pub version: String,
    pub job_id: i64,
    pub files: i64,
    pub bytes: i64,
    pub taken_at: String,
    /// Whether the store holds this build's pages.
    pub stored: bool,
    /// The files the store holds, one to a line.
    pub stored_files: String,
}

/// An object of a stage of a repository that the store holds.
#[derive(Debug, Clone)]
pub struct StoredObject {
    /// Relative to the stage, as a client asks for it.
    pub path: String,
    pub sha256: String,
    /// A package file, as opposed to a part of the index.
    pub package: bool,
    /// How long ago the stage stopped listing it, if it has.
    pub unlisted_seconds: Option<i64>,
}

/// A package build that a repository holds.
#[derive(Debug, Clone)]
pub struct PublishedBuild {
    pub package: String,
    pub arch: String,
    pub version: String,
    pub revision: i64,
    pub job_id: i64,
    pub attempt: i64,
    pub published_at: String,
    /// The build of each dependency it was built against, as
    /// `name=version-revision` separated by blanks. `None` when that
    /// was not recorded.
    pub built_against: Option<String>,
}

/// A change to the list of one stage of a repository, for one
/// architecture.
#[derive(Debug, Clone)]
pub struct StageChange {
    pub repository: String,
    pub arch: String,
    /// The packages that leave the list.
    pub remove: Vec<String>,
    /// The packages that join it or change their build: name, version
    /// and rebuild counter.
    pub set: Vec<(String, String, i64)>,
}

/// The record of a promotion.
#[derive(Debug, Clone)]
pub struct Promotion {
    pub id: i64,
    pub rosdistro: String,
    pub stage: String,
    /// `promote` or `set_back`.
    pub kind: String,
    pub admin: String,
    pub set_back_to: Option<i64>,
    pub summary: String,
    pub created_at: String,
    /// How many builds its list holds. None for a promotion to testing,
    /// whose list is not kept.
    pub builds: i64,
    /// How many of those the repositories no longer store.
    pub missing: i64,
}

/// One build in the list a promotion recorded.
#[derive(Debug, Clone)]
pub struct RecordedBuild {
    pub repository: String,
    pub package: String,
    pub arch: String,
    pub version: String,
    pub revision: i64,
    /// Whether the repository still stores the build.
    pub stored: bool,
}

/// What is kept about a target's testing stage.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TargetStage {
    pub held: bool,
    pub held_by: String,
    pub hold_reason: String,
    /// Why testing is as it is, for showing.
    pub status: String,
    pub promoted_at: Option<String>,
}

/// A rosdistro commit the reconciler took in, or is taking in.
#[derive(Debug, Clone)]
pub struct Intake {
    pub id: i64,
    pub commit: String,
    /// `releases` or `tools`: which part of the rosdistro it takes in.
    pub kind: String,
    /// `checking`, `archiving`, `done` or `failed`.
    pub state: String,
    pub check_job: i64,
    /// What the release check found and which archive jobs run, as JSON.
    pub detail: String,
    pub created_at: String,
}

/// The last build of a package for a target, as the reconciler keeps it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PackageBuild {
    pub package: String,
    /// Where the last build stands: `none`, `building`, `published`,
    /// `failed`, or `stale` when a rebuild was asked for.
    pub state: String,
    /// The package's state as the design names them, for showing.
    pub status: String,
    /// What the last build was made from.
    pub inputs: String,
    pub version: String,
    pub revision: i64,
    pub job_id: Option<i64>,
    /// How many times a build from these inputs has failed.
    pub attempts: i64,
    /// Whether the time for the next retry has come.
    pub retry_due: bool,
    pub next_retry_at: Option<String>,
    pub message: String,
    /// Whether this is a tool of the build system and not a package of
    /// the distribution.
    pub tool: bool,
}

/// A release in the source archive.
#[derive(Debug, Clone)]
pub struct ArchivedRelease {
    pub rosdistro: String,
    pub repository: String,
    pub version: String,
    pub commit: String,
    /// The tarball's hash, which is also its name in the archive.
    pub sha256: String,
    /// Everything recorded about the release, as JSON.
    pub record: String,
}

/// What happened to a job that failed for an infrastructure reason.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Requeue {
    /// It went back in the queue, to start after a delay.
    Requeued,
    /// It had used up its retries and is finished.
    GaveUp,
}

impl Db {
    /// Connects, takes the coordinator lock and brings the schema up to
    /// date. No more than `connections` connections are opened.
    pub fn open(config: Config, connections: usize) -> Result<Db, String> {
        let db = Db {
            config,
            name: format!("ros2ci coordinator {}", ci_crypto::random_token(8)),
            limit: connections.max(1),
            pool: Mutex::new(Pool::default()),
            freed: Condvar::new(),
            calls: AtomicU64::new(0),
            waited_micros: AtomicU64::new(0),
            held_micros: AtomicU64::new(0),
        };
        db.with(migrate).map_err(|e| e.to_string())?;
        Ok(db)
    }

    /// Runs `body` with a connection of its own. Calls run side by side,
    /// up to the number of connections, so what must not be interleaved
    /// with other calls belongs in one transaction that locks its rows.
    pub fn with<T>(
        &self,
        body: impl FnOnce(&mut Connection) -> Result<T, Error>,
    ) -> Result<T, Error> {
        let asked = Instant::now();
        let mut lease = self.lease();
        let got = Instant::now();
        let result = match &mut lease.connection {
            Some(connection) => body(connection),
            None => self
                .connect()
                .and_then(|connection| body(lease.connection.insert(connection))),
        };
        drop(lease);
        let waited = (got - asked).as_micros() as u64;
        let held = got.elapsed().as_micros() as u64;
        self.calls.fetch_add(1, Ordering::Relaxed);
        self.waited_micros.fetch_add(waited, Ordering::Relaxed);
        self.held_micros.fetch_add(held, Ordering::Relaxed);
        THREAD_USE.with(|cell| {
            let before = cell.get();
            cell.set(Use {
                calls: before.calls + 1,
                waited_micros: before.waited_micros + waited,
                held_micros: before.held_micros + held,
            });
        });
        result
    }

    /// The use this thread has made of the connections so far.
    pub fn thread_use() -> Use {
        THREAD_USE.with(Cell::get)
    }

    /// The use every thread together has made of the connections so far.
    pub fn total_use(&self) -> Use {
        Use {
            calls: self.calls.load(Ordering::Relaxed),
            waited_micros: self.waited_micros.load(Ordering::Relaxed),
            held_micros: self.held_micros.load(Ordering::Relaxed),
        }
    }

    /// Waits for an idle connection, or for room to open another.
    fn lease(&self) -> Lease<'_> {
        let mut pool = self.pool.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if let Some(connection) = pool.idle.pop() {
                return Lease {
                    db: self,
                    connection: Some(connection),
                };
            }
            if pool.open < self.limit {
                pool.open += 1;
                return Lease {
                    db: self,
                    connection: None,
                };
            }
            pool = self.freed.wait(pool).unwrap_or_else(|e| e.into_inner());
        }
    }

    /// Opens a connection and makes its session one of this coordinator's.
    ///
    /// Every session holds the coordinator lock, shared, for as long as
    /// it lives, and is let in only if every other holder is a session
    /// of this same coordinator. A session checks after it has the lock,
    /// so of two coordinators that start together at least one sees the
    /// other; and a session that is in keeps every other coordinator out
    /// until it ends. So a coordinator that lost all its sessions, and
    /// finds another in its place, cannot carry on beside it.
    fn connect(&self) -> Result<Connection, Error> {
        let another = || {
            Error::Config(
                "another coordinator is already running against this database".to_string(),
            )
        };
        let mut connection = Connection::connect(&self.config)?;
        connection.query(
            "SELECT set_config('application_name', $1, false)",
            &[self.name.as_str().into()],
        )?;
        let locked = connection
            .query(
                "SELECT pg_try_advisory_lock_shared($1)",
                &[COORDINATOR_LOCK.into()],
            )?
            .first()
            .map(|row| row.bool(0))
            .transpose()?
            .unwrap_or(false);
        if !locked {
            // Held unshared: a coordinator from before there was a pool.
            return Err(another());
        }
        // A session of this coordinator that is just ending can show
        // for a moment without its name, so look more than once.
        for attempt in 0..OTHER_HOLDER_LOOKS {
            if attempt > 0 {
                std::thread::sleep(OTHER_HOLDER_WAIT);
            }
            let others = connection
                .query(
                    "SELECT count(*) FROM pg_locks l
                     LEFT JOIN pg_stat_activity a ON a.pid = l.pid
                     WHERE l.locktype = 'advisory' AND l.granted AND l.objsubid = 1
                       AND l.database = (SELECT oid FROM pg_database
                                         WHERE datname = current_database())
                       AND l.classid::bigint = $1::bigint >> 32
                       AND l.objid::bigint = $1::bigint & 4294967295
                       AND l.pid <> pg_backend_pid()
                       AND a.application_name IS DISTINCT FROM $2",
                    &[COORDINATOR_LOCK.into(), self.name.as_str().into()],
                )?
                .first()
                .ok_or_else(no_row)?
                .int(0)?;
            if others == 0 {
                return Ok(connection);
            }
        }
        Err(another())
    }

    /// Records a stored file, replacing any earlier one of that name.
    pub fn put_stored_file(&self, file: &Artifact, private: bool) -> Result<(), Error> {
        self.with(|c| {
            c.execute(
                "INSERT INTO stored_files (name, size, sha256, private) VALUES ($1, $2, $3, $4)
                 ON CONFLICT (name) DO UPDATE
                 SET size = excluded.size, sha256 = excluded.sha256, private = excluded.private,
                     updated_at = now()",
                &[
                    (&file.path).into(),
                    file.size.into(),
                    (&file.sha256).into(),
                    private.into(),
                ],
            )
            .map(|_| ())
        })
    }

    /// The names of the stored files that are marked private.
    pub fn private_stored_files(&self) -> Result<Vec<String>, Error> {
        self.with(|c| {
            c.query(
                "SELECT name FROM stored_files WHERE private ORDER BY name",
                &[],
            )?
            .iter()
            .map(|row| Ok(row.text(0)?.to_string()))
            .collect()
        })
    }

    /// A stored file's size and hash, with its name in `path`.
    pub fn stored_file(&self, name: &str) -> Result<Option<Artifact>, Error> {
        self.with(|c| {
            c.query(
                "SELECT name, size, sha256 FROM stored_files WHERE name = $1",
                &[name.into()],
            )?
            .first()
            .map(artifact_from_row)
            .transpose()
        })
    }

    pub fn stored_files(&self) -> Result<Vec<Artifact>, Error> {
        self.with(|c| {
            c.query(
                "SELECT name, size, sha256 FROM stored_files ORDER BY name",
                &[],
            )?
            .iter()
            .map(artifact_from_row)
            .collect()
        })
    }

    /// Forgets a stored file. Returns `false` when there was none.
    pub fn delete_stored_file(&self, name: &str) -> Result<bool, Error> {
        self.with(|c| {
            Ok(c.execute("DELETE FROM stored_files WHERE name = $1", &[name.into()])? > 0)
        })
    }

    /// Records a new repository. Returns `false` when the name is taken.
    pub fn create_repository(&self, repository: &Repository) -> Result<bool, Error> {
        self.with(|c| {
            c.transaction(|c| {
                let created = c.execute(
                    "INSERT INTO repositories
                         (name, format, suite, version_suffix, architectures, source_arch,
                          served_as, release)
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8) ON CONFLICT (name) DO NOTHING",
                    &[
                        (&repository.name).into(),
                        repository.format.as_str().into(),
                        (&repository.suite).into(),
                        (&repository.version_suffix).into(),
                        (&repository.architectures.join(" ")).into(),
                        (&repository.source_arch).into(),
                        (&repository.served_as).into(),
                        (&repository.release).into(),
                    ],
                )? > 0;
                if created {
                    c.execute(
                        "INSERT INTO repository_stages (repository, stage)
                         SELECT $1, stage
                         FROM (VALUES ('building'), ('testing'), ('main')) AS stages (stage)",
                        &[(&repository.name).into()],
                    )?;
                }
                Ok(created)
            })
        })
    }

    pub fn repository(&self, name: &str) -> Result<Option<Repository>, Error> {
        self.with(|c| {
            c.query(
                &format!("{REPOSITORY_SELECT} WHERE name = $1"),
                &[name.into()],
            )?
            .first()
            .map(repository_from_row)
            .transpose()
        })
    }

    /// The settings of CI, as they were given, or nothing.
    pub fn ci_settings(&self) -> Result<Option<String>, Error> {
        self.with(|c| {
            c.query("SELECT config FROM ci_settings", &[])?
                .first()
                .map(|row| row.text(0).map(str::to_string))
                .transpose()
        })
    }

    pub fn set_ci_settings(&self, config: &str) -> Result<(), Error> {
        self.with(|c| {
            c.transaction(|c| {
                c.execute("DELETE FROM ci_settings", &[])?;
                c.execute(
                    "INSERT INTO ci_settings (config) VALUES ($1)",
                    &[config.into()],
                )
                .map(|_| ())
            })
        })
    }

    /// Records a change, or its new head if it is known already.
    /// Returns its number here.
    pub fn save_ci_change(
        &self,
        repository: &str,
        git_ref: &str,
        number: Option<i64>,
        head: &str,
    ) -> Result<i64, Error> {
        self.with(|c| {
            c.query(
                "INSERT INTO ci_changes (repository, ref, number, head) VALUES ($1, $2, $3, $4)
                 ON CONFLICT (repository, ref) DO UPDATE SET head = excluded.head
                 RETURNING id",
                &[
                    repository.into(),
                    git_ref.into(),
                    number.into(),
                    head.into(),
                ],
            )?
            .first()
            .ok_or_else(no_row)?
            .int(0)
        })
    }

    pub fn ci_change(&self, id: i64) -> Result<Option<CiChange>, Error> {
        self.with(|c| {
            c.query(
                &format!("{CI_CHANGE_SELECT} WHERE c.id = $2"),
                &[0i64.into(), id.into()],
            )?
            .first()
            .map(ci_change_from_row)
            .transpose()
        })
    }

    /// The change a ref of a repository is, if it is known.
    pub fn ci_change_at(&self, repository: &str, git_ref: &str) -> Result<Option<CiChange>, Error> {
        self.with(|c| {
            c.query(
                &format!("{CI_CHANGE_SELECT} WHERE c.repository = $2 AND c.ref = $3"),
                &[0i64.into(), repository.into(), git_ref.into()],
            )?
            .first()
            .map(ci_change_from_row)
            .transpose()
        })
    }

    /// The changes a forge adapter found that are open, each with
    /// whether `settle_seconds` have passed since its last event.
    pub fn watched_ci_changes(&self, settle_seconds: i64) -> Result<Vec<CiChange>, Error> {
        self.with(|c| {
            c.query(
                &format!(
                    "{CI_CHANGE_SELECT} WHERE c.watched AND c.state = 'open'
                     ORDER BY c.repository, c.number"
                ),
                &[settle_seconds.into()],
            )?
            .iter()
            .map(ci_change_from_row)
            .collect()
        })
    }

    /// Records a pull request as a forge describes it. With `event`,
    /// something happened to it that is to be tested: it is marked, and
    /// the settling time starts again. Returns its number here.
    #[allow(clippy::too_many_arguments)]
    pub fn save_watched_ci_change(
        &self,
        repository: &str,
        git_ref: &str,
        definition: &str,
        pull: &crate::forge::Pull,
        event: bool,
    ) -> Result<i64, Error> {
        self.with(|c| {
            c.query(
                "INSERT INTO ci_changes
                     (repository, ref, number, head, base, title, author, url, description,
                      state, draft, watched, definition, dirty, event_at)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, true, $12, $13,
                         CASE WHEN $13 THEN now() END)
                 ON CONFLICT (repository, ref) DO UPDATE
                 SET number = excluded.number, head = excluded.head, base = excluded.base,
                     title = excluded.title, author = excluded.author, url = excluded.url,
                     description = excluded.description, state = excluded.state,
                     draft = excluded.draft, watched = true, definition = excluded.definition,
                     dirty = ci_changes.dirty OR excluded.dirty,
                     event_at = coalesce(excluded.event_at, ci_changes.event_at)
                 RETURNING id",
                &[
                    repository.into(),
                    git_ref.into(),
                    pull.number.into(),
                    (&pull.head).into(),
                    (&pull.base).into(),
                    (&pull.title).into(),
                    (&pull.author).into(),
                    (&pull.url).into(),
                    (&pull.description).into(),
                    (&pull.state).into(),
                    pull.draft.into(),
                    definition.into(),
                    event.into(),
                ],
            )?
            .first()
            .ok_or_else(no_row)?
            .int(0)
        })
    }

    /// Marks changes as having something to test, from now.
    pub fn touch_ci_changes(&self, ids: &[i64]) -> Result<(), Error> {
        self.with(|c| {
            for id in ids {
                c.execute(
                    "UPDATE ci_changes SET dirty = true, event_at = now() WHERE id = $1",
                    &[(*id).into()],
                )?;
            }
            Ok(())
        })
    }

    /// Records that changes have been looked at: they have nothing left
    /// to test, and this is why they are not run, if they are not.
    pub fn settle_ci_changes(&self, ids: &[i64], blocked: &str, tested: &str) -> Result<(), Error> {
        self.with(|c| {
            for id in ids {
                c.execute(
                    "UPDATE ci_changes SET dirty = false, blocked = $2, tested = $3 WHERE id = $1",
                    &[(*id).into(), blocked.into(), tested.into()],
                )?;
            }
            Ok(())
        })
    }

    /// Records what was said on the forge about a change's not being run.
    pub fn set_ci_blocked_reported(&self, id: i64, said: &str) -> Result<(), Error> {
        self.with(|c| {
            c.execute(
                "UPDATE ci_changes SET blocked_reported = $2 WHERE id = $1",
                &[id.into(), said.into()],
            )
            .map(|_| ())
        })
    }

    /// Whether it is time to look at a watched repository again. If it
    /// is, the time is noted.
    pub fn ci_watch_due(&self, repository: &str, seconds: i64) -> Result<bool, Error> {
        self.with(|c| {
            c.transaction(|c| {
                c.execute(
                    "INSERT INTO ci_watched (repository) VALUES ($1) ON CONFLICT DO NOTHING",
                    &[repository.into()],
                )?;
                Ok(c.execute(
                    "UPDATE ci_watched SET polled_at = now()
                     WHERE repository = $1
                       AND (polled_at IS NULL
                            OR polled_at <= now() - $2::bigint * interval '1 second')",
                    &[repository.into(), seconds.into()],
                )? > 0)
            })
        })
    }

    /// Records the trouble a watched repository's forge gave, or that
    /// it gave none. Returns whether that is news.
    pub fn set_ci_watch_trouble(&self, repository: &str, trouble: &str) -> Result<bool, Error> {
        self.with(|c| {
            Ok(c.execute(
                "UPDATE ci_watched SET trouble = $2 WHERE repository = $1 AND trouble <> $2",
                &[repository.into(), trouble.into()],
            )? > 0)
        })
    }

    /// The watched repositories, each with when it was last looked at
    /// and the trouble its forge gave.
    pub fn ci_watched(&self) -> Result<Vec<(String, Option<String>, String)>, Error> {
        self.with(|c| {
            c.query(
                &format!(
                    "SELECT repository, to_char(polled_at AT TIME ZONE 'UTC', {TIMESTAMP}), trouble
                     FROM ci_watched ORDER BY repository"
                ),
                &[],
            )?
            .iter()
            .map(|row| {
                Ok((
                    row.text(0)?.to_string(),
                    row.get(1).map(str::to_string),
                    row.text(2)?.to_string(),
                ))
            })
            .collect()
        })
    }

    /// The runs that are going and report on any of these changes.
    pub fn ci_runs_reporting_on(&self, changes: &[i64]) -> Result<Vec<i64>, Error> {
        let mut runs = Vec::new();
        self.with(|c| {
            for change in changes {
                let rows = c.query(
                    "SELECT r.id FROM ci_runs r JOIN ci_run_members m ON m.run_id = r.id
                     WHERE m.change_id = $1 AND m.reports AND r.state = 'running'",
                    &[(*change).into()],
                )?;
                for row in rows.iter() {
                    runs.push(row.int(0)?);
                }
            }
            Ok(())
        })?;
        runs.sort_unstable();
        runs.dedup();
        Ok(runs)
    }

    /// Marks which members of a run it reports on.
    pub fn set_ci_run_reports(&self, run: i64, changes: &[i64]) -> Result<(), Error> {
        self.with(|c| {
            for change in changes {
                c.execute(
                    "UPDATE ci_run_members SET reports = true WHERE run_id = $1 AND change_id = $2",
                    &[run.into(), (*change).into()],
                )?;
            }
            Ok(())
        })
    }

    /// A run that another takes the place of says no more on the forge.
    pub fn silence_ci_run(&self, run: i64) -> Result<(), Error> {
        self.with(|c| {
            c.execute(
                "UPDATE ci_run_members SET reports = false WHERE run_id = $1",
                &[run.into()],
            )
            .map(|_| ())
        })
    }

    /// What is still to be said on a forge: for each member a run
    /// reports on whose run's state is not the one last said, the run,
    /// its state, the change, its repository and the commit tested. One
    /// that was tried less than a minute ago is left for later.
    pub fn ci_reports_due(&self) -> Result<Vec<CiReportDue>, Error> {
        self.with(|c| {
            c.query(
                "SELECT r.id, r.state, m.change_id, c.repository, m.head
                 FROM ci_run_members m
                 JOIN ci_runs r ON r.id = m.run_id
                 JOIN ci_changes c ON c.id = m.change_id
                 WHERE m.reports AND m.reported <> r.state
                   AND (m.report_tried_at IS NULL
                        OR m.report_tried_at <= now() - interval '60 seconds')
                 ORDER BY r.id, m.change_id",
                &[],
            )?
            .iter()
            .map(|row| {
                Ok((
                    row.int(0)?,
                    row.text(1)?.to_string(),
                    row.int(2)?,
                    row.text(3)?.to_string(),
                    row.text(4)?.to_string(),
                ))
            })
            .collect()
        })
    }

    /// Records that a run's state was said on the forge for a member,
    /// or, with nothing, that it was tried and is to be tried again
    /// later: only a try that failed holds the next one back.
    pub fn ci_reported(&self, run: i64, change: i64, said: Option<&str>) -> Result<(), Error> {
        self.with(|c| {
            c.execute(
                "UPDATE ci_run_members
                 SET reported = coalesce($3, reported),
                     report_tried_at = CASE WHEN $3::text IS NULL THEN now() END
                 WHERE run_id = $1 AND change_id = $2",
                &[run.into(), change.into(), said.into()],
            )
            .map(|_| ())
        })
    }

    /// Records a run with its members, each at the commit it is tested
    /// at, and the job of each platform, in one transaction. `queue`
    /// queues the jobs and is given the run's number.
    #[allow(clippy::too_many_arguments)]
    pub fn create_ci_run(
        &self,
        definition: &str,
        reason: &str,
        requested_by: &str,
        requested_by_token: Option<i64>,
        rerun_of: Option<i64>,
        members: &[(i64, String)],
    ) -> Result<i64, Error> {
        self.with(|c| {
            c.transaction(|c| {
                let id = c
                    .query(
                        "INSERT INTO ci_runs
                             (definition, reason, requested_by, requested_by_token, rerun_of)
                         VALUES ($1, $2, $3, $4, $5) RETURNING id",
                        &[
                            definition.into(),
                            reason.into(),
                            requested_by.into(),
                            requested_by_token.into(),
                            rerun_of.into(),
                        ],
                    )?
                    .first()
                    .ok_or_else(no_row)?
                    .int(0)?;
                for (change, head) in members {
                    c.execute(
                        "INSERT INTO ci_run_members (run_id, change_id, head) VALUES ($1, $2, $3)",
                        &[id.into(), (*change).into(), head.into()],
                    )?;
                }
                Ok(id)
            })
        })
    }

    pub fn add_ci_run_job(&self, run: i64, platform: &str, job: i64) -> Result<(), Error> {
        self.with(|c| {
            c.execute(
                "INSERT INTO ci_run_jobs (run_id, platform, job_id) VALUES ($1, $2, $3)",
                &[run.into(), platform.into(), job.into()],
            )
            .map(|_| ())
        })
    }

    pub fn ci_run(&self, id: i64) -> Result<Option<CiRun>, Error> {
        self.with(|c| {
            c.query(&format!("{CI_RUN_SELECT} WHERE id = $1"), &[id.into()])?
                .first()
                .map(ci_run_from_row)
                .transpose()
        })
    }

    /// The runs, the newest first: all, or those that are not over.
    pub fn ci_runs(&self, unfinished_only: bool, limit: i64) -> Result<Vec<CiRun>, Error> {
        let only = match unfinished_only {
            true => "WHERE state = 'running'",
            false => "",
        };
        self.with(|c| {
            c.query(
                &format!("{CI_RUN_SELECT} {only} ORDER BY id DESC LIMIT $1"),
                &[limit.into()],
            )?
            .iter()
            .map(ci_run_from_row)
            .collect()
        })
    }

    /// The runs a change was part of, the newest first.
    pub fn ci_runs_of_change(&self, change: i64, limit: i64) -> Result<Vec<CiRun>, Error> {
        self.with(|c| {
            c.query(
                &format!(
                    "{CI_RUN_SELECT} WHERE id IN
                         (SELECT run_id FROM ci_run_members WHERE change_id = $1)
                     ORDER BY id DESC LIMIT $2"
                ),
                &[change.into(), limit.into()],
            )?
            .iter()
            .map(ci_run_from_row)
            .collect()
        })
    }

    /// The members of a run, each with the commit it was tested at.
    pub fn ci_run_members(&self, run: i64) -> Result<Vec<(CiChange, String, bool)>, Error> {
        self.with(|c| {
            c.query(
                &format!(
                    "{} JOIN ci_run_members m ON m.change_id = c.id
                     WHERE m.run_id = $2 ORDER BY c.repository, c.ref",
                    CI_CHANGE_SELECT.replace("\n     FROM", ", m.head, m.reports\n     FROM")
                ),
                &[0i64.into(), run.into()],
            )?
            .iter()
            .map(|row| {
                Ok((
                    ci_change_from_row(row)?,
                    row.text(19)?.to_string(),
                    row.bool(20)?,
                ))
            })
            .collect()
        })
    }

    /// The job of each platform of a run.
    pub fn ci_run_jobs(&self, run: i64) -> Result<Vec<(String, i64)>, Error> {
        self.with(|c| {
            c.query(
                "SELECT platform, job_id FROM ci_run_jobs WHERE run_id = $1 ORDER BY platform",
                &[run.into()],
            )?
            .iter()
            .map(|row| Ok((row.text(0)?.to_string(), row.int(1)?)))
            .collect()
        })
    }

    /// Ends a run that is still going. Returns whether it was.
    pub fn finish_ci_run(&self, run: i64, state: &str) -> Result<bool, Error> {
        self.with(|c| {
            Ok(c.execute(
                "UPDATE ci_runs SET state = $2, finished_at = now()
                 WHERE id = $1 AND state = 'running'",
                &[run.into(), state.into()],
            )? > 0)
        })
    }

    /// The repositories that are served under a name.
    pub fn repositories_served_as(&self, served_as: &str) -> Result<Vec<Repository>, Error> {
        self.with(|c| {
            c.query(
                &format!("{REPOSITORY_SELECT} WHERE served_as = $1 ORDER BY name"),
                &[served_as.into()],
            )?
            .iter()
            .map(repository_from_row)
            .collect()
        })
    }

    /// The job that builds a tool package, by what it is built from.
    pub fn tool_job(&self, build: &str) -> Result<Option<i64>, Error> {
        self.with(|c| {
            Ok(c.query(
                "SELECT job_id FROM tool_jobs WHERE build = $1",
                &[build.into()],
            )?
            .first()
            .and_then(|row| row.int(0).ok()))
        })
    }

    /// Records the job that builds a tool package, in place of any
    /// earlier one.
    pub fn set_tool_job(&self, build: &str, job_id: i64) -> Result<(), Error> {
        self.with(|c| {
            c.execute(
                "INSERT INTO tool_jobs (build, job_id) VALUES ($1, $2)
                 ON CONFLICT (build) DO UPDATE SET job_id = excluded.job_id",
                &[build.into(), job_id.into()],
            )
            .map(|_| ())
        })
    }

    /// Hands out the next rebuild counter for a version of a package:
    /// 1 the first time, and one more each time after. A counter is
    /// never given twice, whether or not its build is ever published.
    pub fn allocate_revision(
        &self,
        repository: &str,
        package: &str,
        version: &str,
    ) -> Result<i64, Error> {
        self.with(|c| {
            c.query(
                "INSERT INTO repository_revisions (repository, package, version, revision)
                 VALUES ($1, $2, $3, 1)
                 ON CONFLICT (repository, package, version)
                 DO UPDATE SET revision = repository_revisions.revision + 1
                 RETURNING revision",
                &[repository.into(), package.into(), version.into()],
            )?
            .first()
            .ok_or_else(no_row)?
            .int(0)
        })
    }

    /// The highest rebuild counter handed out so far, if any.
    pub fn allocated_revision(
        &self,
        repository: &str,
        package: &str,
        version: &str,
    ) -> Result<Option<i64>, Error> {
        self.with(|c| {
            c.query(
                "SELECT revision FROM repository_revisions
                 WHERE repository = $1 AND package = $2 AND version = $3",
                &[repository.into(), package.into(), version.into()],
            )?
            .first()
            .map(|row| row.int(0))
            .transpose()
        })
    }

    /// The builds a stage of a repository lists.
    pub fn stage_builds(
        &self,
        repository: &str,
        stage: Stage,
    ) -> Result<Vec<PublishedBuild>, Error> {
        self.with(|c| {
            c.query(
                &format!(
                    "SELECT {BUILD_COLUMNS}
                     FROM repository_stage_builds s
                     JOIN repository_builds b USING (repository, package, arch, version, revision)
                     WHERE s.repository = $1 AND s.stage = $2 ORDER BY package, arch"
                ),
                &[repository.into(), stage.as_str().into()],
            )?
            .iter()
            .map(published_build_from_row)
            .collect()
        })
    }

    /// The build of a package for an architecture that the building
    /// stage lists, if any.
    pub fn repository_build(
        &self,
        repository: &str,
        package: &str,
        arch: &str,
    ) -> Result<Option<PublishedBuild>, Error> {
        self.with(|c| {
            c.query(
                &format!(
                    "SELECT {BUILD_COLUMNS}
                     FROM repository_stage_builds s
                     JOIN repository_builds b USING (repository, package, arch, version, revision)
                     WHERE s.repository = $1 AND s.stage = 'building'
                       AND s.package = $2 AND s.arch = $3"
                ),
                &[repository.into(), package.into(), arch.into()],
            )?
            .first()
            .map(published_build_from_row)
            .transpose()
        })
    }

    /// One build that a repository stores, whichever stages list it.
    pub fn stored_build(
        &self,
        repository: &str,
        package: &str,
        arch: &str,
        version: &str,
        revision: i64,
    ) -> Result<Option<PublishedBuild>, Error> {
        self.with(|c| {
            c.query(
                &format!(
                    "SELECT {BUILD_COLUMNS} FROM repository_builds b
                     WHERE repository = $1 AND package = $2 AND arch = $3
                       AND version = $4 AND revision = $5"
                ),
                &[
                    repository.into(),
                    package.into(),
                    arch.into(),
                    version.into(),
                    revision.into(),
                ],
            )?
            .first()
            .map(published_build_from_row)
            .transpose()
        })
    }

    /// Stores a build and makes it the one the building stage lists for
    /// its package and architecture, in one transaction. The index of
    /// the building stage is then out of date. The build it replaces in
    /// the list stays stored for as long as another stage lists it;
    /// [`Db::sweep_repository`] finds out when nothing does.
    #[allow(clippy::too_many_arguments)]
    pub fn publish_build(
        &self,
        repository: &str,
        package: &str,
        arch: &str,
        version: &str,
        revision: i64,
        job_id: i64,
        attempt: i64,
        built_against: Option<&str>,
        files: &[Planned],
    ) -> Result<(), Error> {
        self.with(|c| {
            c.transaction(|c| {
                let build: [Param<'_>; 5] = [
                    repository.into(),
                    package.into(),
                    arch.into(),
                    version.into(),
                    revision.into(),
                ];
                // The same build published a second time: what it held
                // before goes, unless it holds the same again.
                c.execute(
                    "INSERT INTO repository_garbage (repository, path)
                     SELECT repository, path FROM repository_files
                     WHERE repository = $1 AND package = $2 AND arch = $3
                       AND version = $4 AND revision = $5
                     ON CONFLICT DO NOTHING",
                    &build,
                )?;
                c.execute(
                    "DELETE FROM repository_files
                     WHERE repository = $1 AND package = $2 AND arch = $3
                       AND version = $4 AND revision = $5",
                    &build,
                )?;
                for file in files {
                    c.execute(
                        "INSERT INTO repository_files
                             (repository, package, arch, version, revision,
                              path, section, size, sha256, metadata)
                         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
                        &[
                            repository.into(),
                            package.into(),
                            arch.into(),
                            version.into(),
                            revision.into(),
                            (&file.path).into(),
                            (&file.section).into(),
                            file.size.into(),
                            (&file.sha256).into(),
                            (&file.metadata).into(),
                        ],
                    )?;
                    // A path that is in use again is not to be removed.
                    c.execute(
                        "DELETE FROM repository_garbage WHERE repository = $1 AND path = $2",
                        &[repository.into(), (&file.path).into()],
                    )?;
                }
                c.execute(
                    "INSERT INTO repository_builds
                         (repository, package, arch, version, revision, job_id, attempt,
                          built_against)
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
                     ON CONFLICT (repository, package, arch, version, revision) DO UPDATE
                     SET job_id = excluded.job_id, attempt = excluded.attempt,
                         built_against = excluded.built_against, published_at = now()",
                    &[
                        repository.into(),
                        package.into(),
                        arch.into(),
                        version.into(),
                        revision.into(),
                        job_id.into(),
                        attempt.into(),
                        built_against.into(),
                    ],
                )?;
                c.execute(
                    "INSERT INTO repository_stage_builds
                         (repository, stage, package, arch, version, revision)
                     VALUES ($1, 'building', $2, $3, $4, $5)
                     ON CONFLICT (repository, stage, package, arch) DO UPDATE
                     SET version = excluded.version, revision = excluded.revision,
                         listed_at = now()",
                    &build,
                )?;
                // Every stage that lists this build: building now does.
                c.execute(
                    "UPDATE repository_stages SET index_stale = true
                     WHERE repository = $1 AND stage IN
                         (SELECT stage FROM repository_stage_builds
                          WHERE repository = $1 AND package = $2 AND arch = $3
                            AND version = $4 AND revision = $5)",
                    &build,
                )?;
                Ok(())
            })
        })
    }

    /// Writes down what a stored build was built against, for a build
    /// from before that was recorded.
    pub fn set_built_against(
        &self,
        repository: &str,
        package: &str,
        arch: &str,
        version: &str,
        revision: i64,
        built_against: &str,
    ) -> Result<(), Error> {
        self.with(|c| {
            c.execute(
                "UPDATE repository_builds SET built_against = $6
                 WHERE repository = $1 AND package = $2 AND arch = $3
                   AND version = $4 AND revision = $5 AND built_against IS NULL",
                &[
                    repository.into(),
                    package.into(),
                    arch.into(),
                    version.into(),
                    revision.into(),
                    built_against.into(),
                ],
            )
            .map(|_| ())
        })
    }

    /// The stages of a repository whose list changed since their index
    /// was last written.
    pub fn stale_stages(&self, repository: &str) -> Result<Vec<Stage>, Error> {
        self.with(|c| {
            c.query(
                "SELECT stage FROM repository_stages WHERE repository = $1 AND index_stale",
                &[repository.into()],
            )?
            .iter()
            .map(|row| stage_from_text(row.text(0)?))
            .collect()
        })
    }

    /// The repositories with a stage whose index is out of date.
    pub fn stale_repositories(&self) -> Result<Vec<String>, Error> {
        self.with(|c| {
            c.query(
                "SELECT DISTINCT repository FROM repository_stages
                 WHERE index_stale ORDER BY repository",
                &[],
            )?
            .iter()
            .map(|row| row.text(0).map(str::to_string))
            .collect()
        })
    }

    /// Records that the index of a stage was written from its present
    /// list. The caller holds the lock on publishing, so nothing changed
    /// between.
    pub fn stage_written(&self, repository: &str, stage: Stage) -> Result<(), Error> {
        self.with(|c| {
            c.execute(
                "UPDATE repository_stages SET index_stale = false, stored = false
                 WHERE repository = $1 AND stage = $2",
                &[repository.into(), stage.as_str().into()],
            )
            .map(|_| ())
        })
    }

    /// The stages of a repository whose copy in the store is not what
    /// is on disk.
    pub fn unstored_stages(&self, repository: &str) -> Result<Vec<Stage>, Error> {
        self.with(|c| {
            c.query(
                "SELECT stage FROM repository_stages WHERE repository = $1 AND NOT stored",
                &[repository.into()],
            )?
            .iter()
            .map(|row| stage_from_text(row.text(0)?))
            .collect()
        })
    }

    /// Every stage whose copy in the store is not what is on disk, with
    /// its repository.
    pub fn unstored(&self) -> Result<Vec<(String, Stage)>, Error> {
        self.with(|c| {
            c.query(
                "SELECT repository, stage FROM repository_stages
                 WHERE NOT stored ORDER BY repository",
                &[],
            )?
            .iter()
            .map(|row| Ok((row.text(0)?.to_string(), stage_from_text(row.text(1)?)?)))
            .collect()
        })
    }

    /// Records that the store's copy of a stage is what is on disk.
    pub fn stage_stored(&self, repository: &str, stage: Stage) -> Result<(), Error> {
        self.with(|c| {
            c.execute(
                "UPDATE repository_stages SET stored = true
                 WHERE repository = $1 AND stage = $2",
                &[repository.into(), stage.as_str().into()],
            )
            .map(|_| ())
        })
    }

    /// The package files of the builds a stage lists: path, SHA-256 and
    /// size of each.
    pub fn stage_packages(
        &self,
        repository: &str,
        stage: Stage,
    ) -> Result<Vec<(String, String, i64)>, Error> {
        self.with(|c| {
            c.query(
                "SELECT f.path, f.sha256, f.size
                 FROM repository_stage_builds s
                 JOIN repository_files f USING (repository, package, arch, version, revision)
                 WHERE s.repository = $1 AND s.stage = $2",
                &[repository.into(), stage.as_str().into()],
            )?
            .iter()
            .map(|row| {
                Ok((
                    row.text(0)?.to_string(),
                    row.text(1)?.to_string(),
                    row.int(2)?,
                ))
            })
            .collect()
        })
    }

    /// What the store holds of a stage.
    pub fn stored_objects(
        &self,
        repository: &str,
        stage: Stage,
    ) -> Result<Vec<StoredObject>, Error> {
        self.with(|c| {
            c.query(
                "SELECT path, sha256, package,
                        EXTRACT(EPOCH FROM now() - unlisted_at)::bigint
                 FROM repository_objects WHERE repository = $1 AND stage = $2",
                &[repository.into(), stage.as_str().into()],
            )?
            .iter()
            .map(|row| {
                Ok(StoredObject {
                    path: row.text(0)?.to_string(),
                    sha256: row.text(1)?.to_string(),
                    package: row.bool(2)?,
                    unlisted_seconds: row.opt_int(3)?,
                })
            })
            .collect()
        })
    }

    /// Another stage of the repository whose copy in the store holds
    /// this package file.
    pub fn stage_storing(
        &self,
        repository: &str,
        stage: Stage,
        path: &str,
        sha256: &str,
    ) -> Result<Option<Stage>, Error> {
        self.with(|c| {
            c.query(
                "SELECT stage FROM repository_objects
                 WHERE repository = $1 AND stage <> $2 AND path = $3 AND sha256 = $4 AND package
                 LIMIT 1",
                &[
                    repository.into(),
                    stage.as_str().into(),
                    path.into(),
                    sha256.into(),
                ],
            )?
            .first()
            .map(|row| stage_from_text(row.text(0)?))
            .transpose()
        })
    }

    /// Records an object the store now holds.
    pub fn object_stored(
        &self,
        repository: &str,
        stage: Stage,
        path: &str,
        sha256: &str,
        package: bool,
    ) -> Result<(), Error> {
        self.with(|c| {
            c.execute(
                "INSERT INTO repository_objects (repository, stage, path, sha256, package)
                 VALUES ($1, $2, $3, $4, $5)
                 ON CONFLICT (repository, stage, path)
                 DO UPDATE SET sha256 = $4, package = $5, unlisted_at = NULL",
                &[
                    repository.into(),
                    stage.as_str().into(),
                    path.into(),
                    sha256.into(),
                    package.into(),
                ],
            )
            .map(|_| ())
        })
    }

    /// Records whether the stage still lists these objects: one that it
    /// does not is kept in the store for a while from now.
    pub fn objects_listed(
        &self,
        repository: &str,
        stage: Stage,
        paths: &[&str],
        listed: bool,
    ) -> Result<(), Error> {
        let sql = if listed {
            "UPDATE repository_objects SET unlisted_at = NULL
             WHERE repository = $1 AND stage = $2 AND path = $3"
        } else {
            "UPDATE repository_objects SET unlisted_at = now()
             WHERE repository = $1 AND stage = $2 AND path = $3 AND unlisted_at IS NULL"
        };
        self.with(|c| {
            for path in paths {
                c.execute(
                    sql,
                    &[repository.into(), stage.as_str().into(), (*path).into()],
                )?;
            }
            Ok(())
        })
    }

    /// Forgets an object that was removed from the store.
    pub fn object_removed(&self, repository: &str, stage: Stage, path: &str) -> Result<(), Error> {
        self.with(|c| {
            c.execute(
                "DELETE FROM repository_objects
                 WHERE repository = $1 AND stage = $2 AND path = $3",
                &[repository.into(), stage.as_str().into(), path.into()],
            )
            .map(|_| ())
        })
    }

    /// Records the documentation taken from a build. It is then to be
    /// stored again.
    pub fn docs_taken(
        &self,
        rosdistro: &str,
        package: &str,
        version: &str,
        job_id: i64,
        files: i64,
        bytes: i64,
    ) -> Result<(), Error> {
        self.with(|c| {
            c.execute(
                "INSERT INTO package_docs (rosdistro, package, version, job_id, files, bytes)
                 VALUES ($1, $2, $3, $4, $5, $6)
                 ON CONFLICT (rosdistro, package) DO UPDATE
                 SET version = $3, job_id = $4, files = $5, bytes = $6,
                     taken_at = now(), stored = false",
                &[
                    rosdistro.into(),
                    package.into(),
                    version.into(),
                    job_id.into(),
                    files.into(),
                    bytes.into(),
                ],
            )
            .map(|_| ())
        })
    }

    /// The documentation held, in the order of rosdistro and package.
    pub fn package_docs(&self) -> Result<Vec<PackageDocs>, Error> {
        self.with(|c| {
            c.query(
                "SELECT rosdistro, package, version, job_id, files, bytes,
                        to_char(taken_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"'),
                        stored, stored_files
                 FROM package_docs ORDER BY rosdistro, package",
                &[],
            )?
            .iter()
            .map(|row| {
                Ok(PackageDocs {
                    rosdistro: row.text(0)?.to_string(),
                    package: row.text(1)?.to_string(),
                    version: row.text(2)?.to_string(),
                    job_id: row.int(3)?,
                    files: row.int(4)?,
                    bytes: row.int(5)?,
                    taken_at: row.text(6)?.to_string(),
                    stored: row.bool(7)?,
                    stored_files: row.text(8)?.to_string(),
                })
            })
            .collect()
        })
    }

    /// Records what the store holds of a package's documentation, if
    /// the documentation is still that of this build.
    pub fn docs_stored(
        &self,
        rosdistro: &str,
        package: &str,
        job_id: i64,
        stored_files: &str,
    ) -> Result<(), Error> {
        self.with(|c| {
            c.execute(
                "UPDATE package_docs SET stored_files = $4, stored = (job_id = $3)
                 WHERE rosdistro = $1 AND package = $2",
                &[
                    rosdistro.into(),
                    package.into(),
                    job_id.into(),
                    stored_files.into(),
                ],
            )
            .map(|_| ())
        })
    }

    /// Says which store the documentation is put in. Another than last
    /// time holds nothing yet. Returns whether it was another.
    pub fn docs_stored_in(&self, url: &str) -> Result<bool, Error> {
        self.with(|c| {
            c.transaction(|c| {
                let before = c
                    .query("SELECT url FROM docs_store", &[])?
                    .first()
                    .map(|row| row.text(0).map(str::to_string))
                    .transpose()?;
                if before.as_deref() == Some(url) {
                    return Ok(false);
                }
                c.execute("DELETE FROM docs_store", &[])?;
                c.execute("INSERT INTO docs_store (url) VALUES ($1)", &[url.into()])?;
                c.execute(
                    "UPDATE package_docs SET stored = false, stored_files = ''",
                    &[],
                )?;
                Ok(before.is_some())
            })
        })
    }

    /// Says which store the repositories are put in. If it is another
    /// than last time, nothing is in it yet: what was recorded of the
    /// old one is forgotten, and every stage is to be stored. Returns
    /// whether it was another.
    pub fn repositories_stored_in(&self, url: &str) -> Result<bool, Error> {
        self.with(|c| {
            c.transaction(|c| {
                let before = c
                    .query("SELECT url FROM repository_store", &[])?
                    .first()
                    .map(|row| row.text(0).map(str::to_string))
                    .transpose()?;
                if before.as_deref() == Some(url) {
                    return Ok(false);
                }
                c.execute("DELETE FROM repository_store", &[])?;
                c.execute(
                    "INSERT INTO repository_store (url) VALUES ($1)",
                    &[url.into()],
                )?;
                c.execute("DELETE FROM repository_objects", &[])?;
                c.execute("UPDATE repository_stages SET stored = false", &[])?;
                Ok(before.is_some())
            })
        })
    }

    /// Stops storing the builds of a repository that nothing needs any
    /// more: those that no stage lists, and that none of the last
    /// `kept_records` records of main does either. Returns the paths of
    /// every file that is now to be removed, these and any left from
    /// before. To be called only while every stage's index is written,
    /// with the lock on publishing held: until then an index on disk
    /// may still name a file of a build that left its list.
    pub fn sweep_repository(
        &self,
        repository: &str,
        kept_records: i64,
    ) -> Result<Vec<String>, Error> {
        // A build, named `x`, that nothing lists.
        const UNLISTED: &str = "NOT EXISTS (
                SELECT 1 FROM repository_stage_builds s
                WHERE s.repository = x.repository AND s.package = x.package
                  AND s.arch = x.arch AND s.version = x.version AND s.revision = x.revision)
            AND NOT EXISTS (
                SELECT 1 FROM promotion_builds p
                WHERE p.repository = x.repository AND p.package = x.package
                  AND p.arch = x.arch AND p.version = x.version AND p.revision = x.revision
                  AND p.promotion IN (
                      SELECT id FROM (
                          SELECT id, row_number() OVER
                              (PARTITION BY rosdistro ORDER BY id DESC) AS place
                          FROM promotions WHERE stage = 'main') ranked
                      WHERE place <= $2))";
        self.with(|c| {
            c.transaction(|c| {
                let params: [Param<'_>; 2] = [repository.into(), kept_records.into()];
                c.execute(
                    &format!(
                        "INSERT INTO repository_garbage (repository, path)
                         SELECT x.repository, x.path FROM repository_files x
                         WHERE x.repository = $1 AND {UNLISTED}
                         ON CONFLICT DO NOTHING"
                    ),
                    &params,
                )?;
                c.execute(
                    &format!(
                        "DELETE FROM repository_files x WHERE x.repository = $1 AND {UNLISTED}"
                    ),
                    &params,
                )?;
                c.execute(
                    &format!(
                        "DELETE FROM repository_builds x WHERE x.repository = $1 AND {UNLISTED}"
                    ),
                    &params,
                )?;
                c.query(
                    "SELECT path FROM repository_garbage WHERE repository = $1",
                    &[repository.into()],
                )?
                .iter()
                .map(|row| row.text(0).map(str::to_string))
                .collect()
            })
        })
    }

    /// Records that the files [`Db::sweep_repository`] named were
    /// removed.
    pub fn garbage_removed(&self, repository: &str) -> Result<(), Error> {
        self.with(|c| {
            c.execute(
                "DELETE FROM repository_garbage WHERE repository = $1",
                &[repository.into()],
            )
            .map(|_| ())
        })
    }

    /// Changes the lists of a stage and records the promotion, in one
    /// transaction. The indexes of the stages changed are then out of
    /// date. With `record_lists`, the list the stage then has in each
    /// of those repositories is kept with the record: the builds filed
    /// under the distribution's name, which are its own. Returns the
    /// record's number.
    #[allow(clippy::too_many_arguments)]
    pub fn apply_promotion(
        &self,
        stage: Stage,
        rosdistro: &str,
        kind: &str,
        admin: &str,
        set_back_to: Option<i64>,
        summary: &str,
        changes: &[StageChange],
        record_lists: Option<&[String]>,
    ) -> Result<i64, Error> {
        self.with(|c| {
            c.transaction(|c| {
                for change in changes {
                    for package in &change.remove {
                        c.execute(
                            "DELETE FROM repository_stage_builds
                             WHERE repository = $1 AND stage = $2 AND package = $3 AND arch = $4",
                            &[
                                (&change.repository).into(),
                                stage.as_str().into(),
                                package.into(),
                                (&change.arch).into(),
                            ],
                        )?;
                    }
                    for (package, version, revision) in &change.set {
                        c.execute(
                            "INSERT INTO repository_stage_builds
                                 (repository, stage, package, arch, version, revision)
                             VALUES ($1, $2, $3, $4, $5, $6)
                             ON CONFLICT (repository, stage, package, arch) DO UPDATE
                             SET version = excluded.version, revision = excluded.revision,
                                 listed_at = now()",
                            &[
                                (&change.repository).into(),
                                stage.as_str().into(),
                                package.into(),
                                (&change.arch).into(),
                                version.into(),
                                (*revision).into(),
                            ],
                        )?;
                    }
                    if !change.remove.is_empty() || !change.set.is_empty() {
                        c.execute(
                            "UPDATE repository_stages SET index_stale = true
                             WHERE repository = $1 AND stage = $2",
                            &[(&change.repository).into(), stage.as_str().into()],
                        )?;
                    }
                }
                let id = c
                    .query(
                        "INSERT INTO promotions (rosdistro, stage, kind, admin, set_back_to, summary)
                         VALUES ($1, $2, $3, $4, $5, $6) RETURNING id",
                        &[
                            rosdistro.into(),
                            stage.as_str().into(),
                            kind.into(),
                            admin.into(),
                            set_back_to.into(),
                            summary.into(),
                        ],
                    )?
                    .first()
                    .ok_or_else(no_row)?
                    .int(0)?;
                for repository in record_lists.unwrap_or_default() {
                    c.execute(
                        "INSERT INTO promotion_builds
                             (promotion, repository, package, arch, version, revision)
                         SELECT $1, repository, package, arch, version, revision
                         FROM repository_stage_builds
                         WHERE repository = $2 AND stage = $3
                           AND starts_with(package, $4 || '.')",
                        &[
                            id.into(),
                            repository.into(),
                            stage.as_str().into(),
                            rosdistro.into(),
                        ],
                    )?;
                }
                Ok(id)
            })
        })
    }

    /// The records of the promotions of a stage, the newest first.
    pub fn promotions(&self, stage: Stage, limit: i64) -> Result<Vec<Promotion>, Error> {
        self.with(|c| {
            c.query(
                &format!("{PROMOTION_SELECT} WHERE r.stage = $1 ORDER BY r.id DESC LIMIT $2"),
                &[stage.as_str().into(), limit.into()],
            )?
            .iter()
            .map(promotion_from_row)
            .collect()
        })
    }

    /// The last promotion of a stage for a distribution.
    pub fn last_promotion(
        &self,
        stage: Stage,
        rosdistro: &str,
    ) -> Result<Option<Promotion>, Error> {
        self.with(|c| {
            c.query(
                &format!(
                    "{PROMOTION_SELECT} WHERE r.stage = $1 AND r.rosdistro = $2
                     ORDER BY r.id DESC LIMIT 1"
                ),
                &[stage.as_str().into(), rosdistro.into()],
            )?
            .first()
            .map(promotion_from_row)
            .transpose()
        })
    }

    pub fn promotion(&self, id: i64) -> Result<Option<Promotion>, Error> {
        self.with(|c| {
            c.query(&format!("{PROMOTION_SELECT} WHERE r.id = $1"), &[id.into()])?
                .first()
                .map(promotion_from_row)
                .transpose()
        })
    }

    /// The list a promotion recorded.
    pub fn promotion_builds(&self, id: i64) -> Result<Vec<RecordedBuild>, Error> {
        self.with(|c| {
            c.query(
                "SELECT p.repository, p.package, p.arch, p.version, p.revision,
                        EXISTS (SELECT 1 FROM repository_builds b
                                WHERE b.repository = p.repository AND b.package = p.package
                                  AND b.arch = p.arch AND b.version = p.version
                                  AND b.revision = p.revision)
                 FROM promotion_builds p WHERE p.promotion = $1
                 ORDER BY p.repository, p.arch, p.package",
                &[id.into()],
            )?
            .iter()
            .map(|row| {
                Ok(RecordedBuild {
                    repository: row.text(0)?.to_string(),
                    package: row.text(1)?.to_string(),
                    arch: row.text(2)?.to_string(),
                    version: row.text(3)?.to_string(),
                    revision: row.int(4)?,
                    stored: row.bool(5)?,
                })
            })
            .collect()
        })
    }

    /// What is kept about the testing stage of each target, by name.
    pub fn target_stages(&self) -> Result<BTreeMap<String, TargetStage>, Error> {
        self.with(|c| {
            c.query(
                &format!(
                    "SELECT target, held, held_by, hold_reason, status,
                            to_char(promoted_at AT TIME ZONE 'UTC', {TIMESTAMP})
                     FROM target_stages"
                ),
                &[],
            )?
            .iter()
            .map(|row| {
                Ok((
                    row.text(0)?.to_string(),
                    TargetStage {
                        held: row.bool(1)?,
                        held_by: row.text(2)?.to_string(),
                        hold_reason: row.text(3)?.to_string(),
                        status: row.text(4)?.to_string(),
                        promoted_at: row.get(5).map(str::to_string),
                    },
                ))
            })
            .collect()
        })
    }

    /// Holds a target's testing stage, or lifts the hold.
    pub fn hold_target_stage(
        &self,
        target: &str,
        held: bool,
        admin: &str,
        reason: &str,
    ) -> Result<(), Error> {
        self.with(|c| {
            c.execute(
                "INSERT INTO target_stages (target, held, held_by, hold_reason)
                 VALUES ($1, $2, $3, $4)
                 ON CONFLICT (target) DO UPDATE
                 SET held = excluded.held, held_by = excluded.held_by,
                     hold_reason = excluded.hold_reason",
                &[target.into(), held.into(), admin.into(), reason.into()],
            )
            .map(|_| ())
        })
    }

    /// Writes why a target's testing stage is as it is, and with
    /// `promoted`, that it was promoted now.
    pub fn save_target_stage_status(
        &self,
        target: &str,
        status: &str,
        promoted: bool,
    ) -> Result<(), Error> {
        self.with(|c| {
            c.execute(
                "INSERT INTO target_stages (target, status, promoted_at)
                 VALUES ($1, $2, CASE WHEN $3 THEN now() END)
                 ON CONFLICT (target) DO UPDATE
                 SET status = excluded.status,
                     promoted_at = coalesce(excluded.promoted_at, target_stages.promoted_at)",
                &[target.into(), status.into(), promoted.into()],
            )
            .map(|_| ())
        })
    }

    pub fn archive_release(
        &self,
        release: &ArchivedRelease,
        job_id: i64,
        attempt: i64,
    ) -> Result<(), Error> {
        self.with(|c| {
            c.execute(
                "INSERT INTO source_archive
                     (rosdistro, repository, version, commit_id, sha256, record, job_id, attempt)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
                &[
                    (&release.rosdistro).into(),
                    (&release.repository).into(),
                    (&release.version).into(),
                    (&release.commit).into(),
                    (&release.sha256).into(),
                    (&release.record).into(),
                    job_id.into(),
                    attempt.into(),
                ],
            )
            .map(|_| ())
        })
    }

    /// Replaces what is recorded about an archived release. The tarball
    /// and the commit it came from are not touched.
    pub fn complete_archive_record(
        &self,
        rosdistro: &str,
        repository: &str,
        version: &str,
        record: &str,
    ) -> Result<(), Error> {
        self.with(|c| {
            c.execute(
                "UPDATE source_archive SET record = $4
                 WHERE rosdistro = $1 AND repository = $2 AND version = $3",
                &[
                    rosdistro.into(),
                    repository.into(),
                    version.into(),
                    record.into(),
                ],
            )
            .map(|_| ())
        })
    }

    pub fn archived_release(
        &self,
        rosdistro: &str,
        repository: &str,
        version: &str,
    ) -> Result<Option<ArchivedRelease>, Error> {
        self.with(|c| {
            c.query(
                "SELECT rosdistro, repository, version, commit_id, sha256, record
                 FROM source_archive
                 WHERE rosdistro = $1 AND repository = $2 AND version = $3",
                &[rosdistro.into(), repository.into(), version.into()],
            )?
            .first()
            .map(archived_release_from_row)
            .transpose()
        })
    }

    /// The archived releases of a ROS distribution among those named,
    /// each as a repository and a version, in one query.
    pub fn archived_releases_of(
        &self,
        rosdistro: &str,
        releases: &[(&str, &str)],
    ) -> Result<Vec<ArchivedRelease>, Error> {
        let named = ci_json::Value::Array(
            releases
                .iter()
                .map(|(repository, version)| {
                    ci_json::Value::object([
                        ("repository", ci_json::Value::from(*repository)),
                        ("version", ci_json::Value::from(*version)),
                    ])
                })
                .collect(),
        )
        .to_json();
        self.with(|c| {
            c.query(
                "SELECT a.rosdistro, a.repository, a.version, a.commit_id, a.sha256, a.record
                 FROM source_archive a
                 JOIN jsonb_to_recordset($2::jsonb) AS named (repository text, version text)
                   ON a.repository = named.repository AND a.version = named.version
                 WHERE a.rosdistro = $1",
                &[rosdistro.into(), named.as_str().into()],
            )?
            .iter()
            .map(archived_release_from_row)
            .collect()
        })
    }

    /// Every archived release of a ROS distribution, oldest first.
    pub fn archived_releases(&self, rosdistro: &str) -> Result<Vec<ArchivedRelease>, Error> {
        self.with(|c| {
            c.query(
                "SELECT rosdistro, repository, version, commit_id, sha256, record
                 FROM source_archive WHERE rosdistro = $1
                 ORDER BY archived_at, repository, version",
                &[rosdistro.into()],
            )?
            .iter()
            .map(archived_release_from_row)
            .collect()
        })
    }

    /// Whether any release was archived as a tarball of this hash.
    pub fn archived_tarball(&self, sha256: &str) -> Result<bool, Error> {
        self.with(|c| {
            Ok(!c
                .query(
                    "SELECT 1 FROM source_archive WHERE sha256 = $1 LIMIT 1",
                    &[sha256.into()],
                )?
                .is_empty())
        })
    }

    /// The reconciler's settings for every distribution, in the order
    /// of their names.
    pub fn reconciler_configs(&self) -> Result<Vec<String>, Error> {
        self.with(|c| {
            c.query("SELECT config FROM reconciler ORDER BY rosdistro", &[])?
                .iter()
                .map(|row| row.text(0).map(str::to_string))
                .collect()
        })
    }

    /// Stores the reconciler's settings for a distribution, and makes it
    /// look at the distribution's rosdistro at once.
    pub fn set_reconciler_config(&self, rosdistro: &str, config: &str) -> Result<(), Error> {
        self.with(|c| {
            c.execute(
                "INSERT INTO reconciler (rosdistro, config) VALUES ($1, $2)
                 ON CONFLICT (rosdistro)
                 DO UPDATE SET config = excluded.config, polled_at = NULL",
                &[rosdistro.into(), config.into()],
            )
            .map(|_| ())
        })
    }

    /// Removes the reconciler's settings for a distribution. Whether
    /// there were any.
    pub fn remove_reconciler_config(&self, rosdistro: &str) -> Result<bool, Error> {
        self.with(|c| {
            Ok(c.execute(
                "DELETE FROM reconciler WHERE rosdistro = $1",
                &[rosdistro.into()],
            )? > 0)
        })
    }

    /// Whether it is time to ask a distribution's rosdistro for its
    /// commit again. If it is, the time of asking is recorded.
    pub fn reconciler_poll_due(&self, rosdistro: &str, seconds: i64) -> Result<bool, Error> {
        self.with(|c| {
            Ok(c.execute(
                "UPDATE reconciler SET polled_at = now()
                 WHERE rosdistro = $1 AND (polled_at IS NULL
                     OR polled_at < now() - $2::bigint * interval '1 second')",
                &[rosdistro.into(), seconds.into()],
            )? > 0)
        })
    }

    /// Records that someone asked for a distribution's rosdistro to be
    /// taken in again, or every distribution's. How many were asked for.
    pub fn ask_for_intake(&self, rosdistro: Option<&str>) -> Result<u64, Error> {
        self.with(|c| match rosdistro {
            Some(rosdistro) => c.execute(
                "UPDATE reconciler SET intake_asked = true WHERE rosdistro = $1",
                &[rosdistro.into()],
            ),
            None => c.execute("UPDATE reconciler SET intake_asked = true", &[]),
        })
    }

    /// Whether someone asked for a distribution's rosdistro to be taken
    /// in again. Asking is used up by this.
    pub fn take_intake_request(&self, rosdistro: &str) -> Result<bool, Error> {
        self.with(|c| {
            Ok(c.execute(
                "UPDATE reconciler SET intake_asked = false
                 WHERE rosdistro = $1 AND intake_asked",
                &[rosdistro.into()],
            )? > 0)
        })
    }

    fn intake_where(&self, rosdistro: &str, condition: &str) -> Result<Option<Intake>, Error> {
        self.with(|c| {
            c.query(
                &format!(
                    "SELECT id, commit_id, state, check_job, detail,
                            to_char(created_at AT TIME ZONE 'UTC', {TIMESTAMP}), kind
                     FROM intakes WHERE rosdistro = $1 {condition} ORDER BY id DESC LIMIT 1"
                ),
                &[rosdistro.into()],
            )?
            .first()
            .map(|row| {
                Ok(Intake {
                    id: row.int(0)?,
                    commit: row.text(1)?.to_string(),
                    state: row.text(2)?.to_string(),
                    check_job: row.int(3)?,
                    detail: row.text(4)?.to_string(),
                    created_at: row.text(5)?.to_string(),
                    kind: row.text(6)?.to_string(),
                })
            })
            .transpose()
        })
    }

    /// The rosdistro commit the reconciler looked at last for a
    /// distribution.
    pub fn latest_intake(&self, rosdistro: &str) -> Result<Option<Intake>, Error> {
        self.intake_where(rosdistro, "")
    }

    /// The last intake of a distribution's releases, or of its tools.
    pub fn latest_intake_of(&self, rosdistro: &str, tools: bool) -> Result<Option<Intake>, Error> {
        self.intake_where(
            rosdistro,
            match tools {
                true => "AND kind = 'tools'",
                false => "AND kind = 'releases'",
            },
        )
    }

    /// The last rosdistro commit whose releases were taken in whole.
    pub fn last_done_intake(&self, rosdistro: &str) -> Result<Option<Intake>, Error> {
        self.intake_where(rosdistro, "AND state = 'done' AND kind = 'releases'")
    }

    /// The last rosdistro commit whose tools were taken in whole.
    pub fn last_done_tools_intake(&self, rosdistro: &str) -> Result<Option<Intake>, Error> {
        self.intake_where(rosdistro, "AND state = 'done' AND kind = 'tools'")
    }

    pub fn start_intake(
        &self,
        rosdistro: &str,
        commit: &str,
        check_job: i64,
        tools: bool,
    ) -> Result<(), Error> {
        let kind = match tools {
            true => "tools",
            false => "releases",
        };
        self.with(|c| {
            c.execute(
                "INSERT INTO intakes (rosdistro, commit_id, state, check_job, kind)
                 VALUES ($1, $2, 'checking', $3, $4)",
                &[
                    rosdistro.into(),
                    commit.into(),
                    check_job.into(),
                    kind.into(),
                ],
            )
            .map(|_| ())
        })
    }

    pub fn update_intake(&self, id: i64, state: &str, detail: &str) -> Result<(), Error> {
        self.with(|c| {
            c.execute(
                "UPDATE intakes SET state = $2, detail = $3,
                        finished_at = CASE WHEN $2 IN ('done', 'failed') THEN now() END
                 WHERE id = $1",
                &[id.into(), state.into(), detail.into()],
            )
            .map(|_| ())
        })
    }

    /// The reconciler's record of every package of a target.
    pub fn package_builds(&self, target: &str) -> Result<Vec<PackageBuild>, Error> {
        self.with(|c| {
            c.query(
                &format!(
                    "SELECT package, state, status, inputs, version, revision, job_id, attempts,
                            coalesce(next_retry_at <= now(), true),
                            to_char(next_retry_at AT TIME ZONE 'UTC', {TIMESTAMP}), message, tool
                     FROM package_builds WHERE target = $1 ORDER BY package"
                ),
                &[target.into()],
            )?
            .iter()
            .map(|row| {
                Ok(PackageBuild {
                    package: row.text(0)?.to_string(),
                    state: row.text(1)?.to_string(),
                    status: row.text(2)?.to_string(),
                    inputs: row.text(3)?.to_string(),
                    version: row.text(4)?.to_string(),
                    revision: row.int(5)?,
                    job_id: row.opt_int(6)?,
                    attempts: row.int(7)?,
                    retry_due: row.bool(8)?,
                    next_retry_at: row.get(9).map(str::to_string),
                    message: row.text(10)?.to_string(),
                    tool: row.bool(11)?,
                })
            })
            .collect()
        })
    }

    /// Writes a package's record. With `retry_in`, the next retry is
    /// set to that many seconds from now; otherwise it is left alone.
    pub fn save_package_build(
        &self,
        target: &str,
        build: &PackageBuild,
        retry_in: Option<i64>,
    ) -> Result<(), Error> {
        self.with(|c| {
            c.execute(
                "INSERT INTO package_builds
                     (target, package, state, status, inputs, version, revision, job_id,
                      attempts, message, next_retry_at, tool)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10,
                         now() + $11::bigint * interval '1 second', $12)
                 ON CONFLICT (target, package) DO UPDATE
                 SET state = excluded.state, status = excluded.status, inputs = excluded.inputs,
                     version = excluded.version, revision = excluded.revision,
                     job_id = excluded.job_id, attempts = excluded.attempts,
                     message = excluded.message, updated_at = now(), tool = excluded.tool,
                     next_retry_at = coalesce(excluded.next_retry_at, package_builds.next_retry_at)",
                &[
                    target.into(),
                    (&build.package).into(),
                    (&build.state).into(),
                    (&build.status).into(),
                    (&build.inputs).into(),
                    (&build.version).into(),
                    build.revision.into(),
                    build.job_id.into(),
                    build.attempts.into(),
                    (&build.message).into(),
                    retry_in.into(),
                    build.tool.into(),
                ],
            )
            .map(|_| ())
        })
    }

    /// Writes how many packages are shown, in one transaction: of a
    /// record that exists, only its status and message change, so that
    /// nothing else written meanwhile is undone.
    pub fn save_package_statuses(
        &self,
        target: &str,
        builds: &[PackageBuild],
    ) -> Result<(), Error> {
        if builds.is_empty() {
            return Ok(());
        }
        self.with(|c| {
            c.transaction(|c| {
                for build in builds {
                    c.execute(
                        "INSERT INTO package_builds
                             (target, package, state, status, inputs, version, revision, job_id,
                              attempts, message, tool)
                         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
                         ON CONFLICT (target, package) DO UPDATE
                         SET status = excluded.status, message = excluded.message,
                             updated_at = now()",
                        &[
                            target.into(),
                            (&build.package).into(),
                            (&build.state).into(),
                            (&build.status).into(),
                            (&build.inputs).into(),
                            (&build.version).into(),
                            build.revision.into(),
                            build.job_id.into(),
                            build.attempts.into(),
                            (&build.message).into(),
                            build.tool.into(),
                        ],
                    )?;
                }
                Ok(())
            })
        })
    }

    /// Whether any target has this name as a tool.
    pub fn is_tool(&self, name: &str) -> Result<bool, Error> {
        self.with(|c| {
            Ok(!c
                .query(
                    "SELECT 1 FROM package_builds WHERE package = $1 AND tool LIMIT 1",
                    &[name.into()],
                )?
                .is_empty())
        })
    }

    /// Makes the last build of a tool count as out of date on every
    /// target of every distribution, and forgets the jobs that built
    /// it, so that it is built again and not taken from them. Returns
    /// how many targets that changed.
    pub fn mark_tool_stale(&self, name: &str) -> Result<u64, Error> {
        self.with(|c| {
            c.transaction(|c| {
                let changed = c.execute(
                    "UPDATE package_builds SET state = 'stale', updated_at = now()
                     WHERE package = $1 AND tool AND state IN ('published', 'failed')",
                    &[name.into()],
                )?;
                if changed > 0 {
                    c.execute(
                        "DELETE FROM tool_jobs WHERE starts_with(build, $1 || ' ')",
                        &[name.into()],
                    )?;
                }
                Ok(changed)
            })
        })
    }

    pub fn forget_package_build(&self, target: &str, package: &str) -> Result<(), Error> {
        self.with(|c| {
            c.execute(
                "DELETE FROM package_builds WHERE target = $1 AND package = $2",
                &[target.into(), package.into()],
            )
            .map(|_| ())
        })
    }

    /// Makes the last build of a package count as out of date, on one
    /// target or on all. Returns how many targets that changed.
    pub fn mark_package_stale(&self, package: &str, target: Option<&str>) -> Result<u64, Error> {
        self.with(|c| {
            c.execute(
                "UPDATE package_builds SET state = 'stale', updated_at = now()
                 WHERE package = $1 AND state IN ('published', 'failed')
                   AND ($2::text IS NULL OR target = $2)",
                &[package.into(), target.into()],
            )
        })
    }

    /// Every file of the builds a stage lists, as its index needs them.
    pub fn stage_files(&self, repository: &str, stage: Stage) -> Result<Vec<Stored>, Error> {
        self.with(|c| {
            c.query(
                "SELECT f.path, f.section, f.metadata
                 FROM repository_stage_builds s
                 JOIN repository_files f USING (repository, package, arch, version, revision)
                 WHERE s.repository = $1 AND s.stage = $2",
                &[repository.into(), stage.as_str().into()],
            )?
            .iter()
            .map(|row| {
                Ok(Stored {
                    path: row.text(0)?.to_string(),
                    section: row.text(1)?.to_string(),
                    metadata: row.text(2)?.to_string(),
                })
            })
            .collect()
        })
    }

    /// The description of a job, if it is running as this attempt on
    /// this worker.
    pub fn held_job_description(
        &self,
        job_id: i64,
        worker_id: i64,
        attempt: i64,
    ) -> Result<Option<String>, Error> {
        self.with(|c| {
            c.query(
                "SELECT description FROM jobs
                 WHERE id = $1 AND state = 'running' AND attempt = $2 AND worker_id = $3",
                &[job_id.into(), attempt.into(), worker_id.into()],
            )?
            .first()
            .map(|row| row.text(0).map(str::to_string))
            .transpose()
        })
    }

    pub fn create_admin_token(
        &self,
        name: &str,
        token_hash: &str,
        class: &str,
        pools: &[String],
        templates: &[String],
    ) -> Result<i64, Error> {
        self.with(|c| {
            c.query(
                "INSERT INTO admin_tokens (name, token_hash, class, pools, templates)
                 VALUES ($1, $2, $3, $4, $5) RETURNING id",
                &[
                    name.into(),
                    token_hash.into(),
                    class.into(),
                    pools.join(" ").as_str().into(),
                    templates.join(" ").as_str().into(),
                ],
            )?
            .first()
            .ok_or_else(no_row)?
            .int(0)
        })
    }

    /// Every token of the admin API, newest first. Their hashes are
    /// never read back.
    pub fn admin_tokens(&self) -> Result<Vec<AdminToken>, Error> {
        self.with(|c| {
            c.query(
                &format!(
                    "SELECT id, name, class, pools, templates, revoked,
                            to_char(created_at AT TIME ZONE 'UTC', {TIMESTAMP})
                     FROM admin_tokens ORDER BY id DESC"
                ),
                &[],
            )?
            .iter()
            .map(admin_token_from_row)
            .collect()
        })
    }

    /// Creates the first admin token, if there is no usable one. Returns
    /// whether it did. The check and the insert are one statement, so two
    /// callers cannot both create a first token.
    pub fn create_first_admin_token(&self, name: &str, token_hash: &str) -> Result<bool, Error> {
        self.with(|c| {
            let created = c.execute(
                "INSERT INTO admin_tokens (name, token_hash)
                 SELECT $1, $2 WHERE NOT EXISTS (SELECT 1 FROM admin_tokens WHERE NOT revoked)",
                &[name.into(), token_hash.into()],
            )?;
            Ok(created > 0)
        })
    }

    /// The admin token with this hash, unless it has been revoked.
    pub fn authenticate_admin(&self, token_hash: &str) -> Result<Option<AdminToken>, Error> {
        self.with(|c| {
            let rows = c.query(
                &format!(
                    "SELECT id, name, class, pools, templates, revoked,
                            to_char(created_at AT TIME ZONE 'UTC', {TIMESTAMP})
                     FROM admin_tokens WHERE token_hash = $1 AND NOT revoked"
                ),
                &[token_hash.into()],
            )?;
            rows.first().map(admin_token_from_row).transpose()
        })
    }

    /// Notes a call of the admin API that was not a plain read.
    pub fn record_admin_call(
        &self,
        token: &AdminToken,
        method: &str,
        path: &str,
        status: u16,
        action: &str,
    ) -> Result<(), Error> {
        self.with(|c| {
            c.execute(
                "INSERT INTO admin_calls (token_id, token_name, class, method, path, status, action)
                 VALUES ($1, $2, $3, $4, $5, $6, $7)",
                &[
                    token.id.into(),
                    (&token.name).into(),
                    (&token.class).into(),
                    method.into(),
                    path.into(),
                    i64::from(status).into(),
                    action.into(),
                ],
            )?;
            Ok(())
        })
    }

    /// The newest calls of the admin API that were not plain reads.
    pub fn admin_calls(&self, limit: i64) -> Result<Vec<AdminCall>, Error> {
        self.with(|c| {
            c.query(
                &format!(
                    "SELECT to_char(at AT TIME ZONE 'UTC', {TIMESTAMP}), token_id, token_name,
                            class, method, path, status, action
                     FROM admin_calls ORDER BY id DESC LIMIT $1"
                ),
                &[limit.into()],
            )?
            .iter()
            .map(|row| {
                Ok(AdminCall {
                    at: row.text(0)?.to_string(),
                    token_id: row.int(1)?,
                    token_name: row.text(2)?.to_string(),
                    class: row.text(3)?.to_string(),
                    method: row.text(4)?.to_string(),
                    path: row.text(5)?.to_string(),
                    status: row.int(6)?,
                    action: row.text(7)?.to_string(),
                })
            })
            .collect()
        })
    }

    /// The newest calls of the admin API that did something, for the
    /// site.
    pub fn admin_actions(&self, limit: i64) -> Result<Vec<AdminCall>, Error> {
        self.with(|c| {
            c.query(
                &format!(
                    "SELECT to_char(at AT TIME ZONE 'UTC', {TIMESTAMP}), token_id, token_name,
                            class, method, path, status, action
                     FROM admin_calls WHERE action <> '' AND status < 300
                     ORDER BY id DESC LIMIT $1"
                ),
                &[limit.into()],
            )?
            .iter()
            .map(|row| {
                Ok(AdminCall {
                    at: row.text(0)?.to_string(),
                    token_id: row.int(1)?,
                    token_name: row.text(2)?.to_string(),
                    class: row.text(3)?.to_string(),
                    method: row.text(4)?.to_string(),
                    path: row.text(5)?.to_string(),
                    status: row.int(6)?,
                    action: row.text(7)?.to_string(),
                })
            })
            .collect()
        })
    }

    /// Stores a job template under a name, in place of any it had.
    pub fn put_template(&self, name: &str, document: &str) -> Result<(), Error> {
        self.with(|c| {
            c.execute(
                "INSERT INTO job_templates (name, document) VALUES ($1, $2)
                 ON CONFLICT (name) DO UPDATE SET document = $2, updated_at = now()",
                &[name.into(), document.into()],
            )?;
            Ok(())
        })
    }

    pub fn template(&self, name: &str) -> Result<Option<String>, Error> {
        self.with(|c| {
            let rows = c.query(
                "SELECT document FROM job_templates WHERE name = $1",
                &[name.into()],
            )?;
            rows.first()
                .map(|row| Ok(row.text(0)?.to_string()))
                .transpose()
        })
    }

    /// Every template with its name, by name.
    pub fn templates(&self) -> Result<Vec<(String, String)>, Error> {
        self.with(|c| {
            c.query(
                "SELECT name, document FROM job_templates ORDER BY name",
                &[],
            )?
            .iter()
            .map(|row| Ok((row.text(0)?.to_string(), row.text(1)?.to_string())))
            .collect()
        })
    }

    pub fn delete_template(&self, name: &str) -> Result<bool, Error> {
        self.with(|c| {
            Ok(c.execute("DELETE FROM job_templates WHERE name = $1", &[name.into()])? > 0)
        })
    }

    /// Pauses a pool: its workers are given no more jobs. Returns
    /// `false` when it was paused already.
    pub fn pause_pool(&self, pool: &str, by: &str) -> Result<bool, Error> {
        self.with(|c| {
            Ok(c.execute(
                "INSERT INTO paused_pools (pool, paused_by) VALUES ($1, $2)
                 ON CONFLICT (pool) DO NOTHING",
                &[pool.into(), by.into()],
            )? > 0)
        })
    }

    /// Returns `false` when the pool was not paused.
    pub fn resume_pool(&self, pool: &str) -> Result<bool, Error> {
        self.with(|c| {
            Ok(c.execute("DELETE FROM paused_pools WHERE pool = $1", &[pool.into()])? > 0)
        })
    }

    /// The pools that are paused, with who paused each and when.
    pub fn paused_pools(&self) -> Result<Vec<(String, String, String)>, Error> {
        self.with(|c| {
            c.query(
                &format!(
                    "SELECT pool, paused_by, to_char(paused_at AT TIME ZONE 'UTC', {TIMESTAMP})
                     FROM paused_pools ORDER BY pool"
                ),
                &[],
            )?
            .iter()
            .map(|row| {
                Ok((
                    row.text(0)?.to_string(),
                    row.text(1)?.to_string(),
                    row.text(2)?.to_string(),
                ))
            })
            .collect()
        })
    }

    /// Every pool a worker token that stands was issued for.
    pub fn pools(&self) -> Result<Vec<String>, Error> {
        self.with(|c| {
            c.query(
                "SELECT DISTINCT pool FROM worker_tokens WHERE NOT revoked ORDER BY pool",
                &[],
            )?
            .iter()
            .map(|row| Ok(row.text(0)?.to_string()))
            .collect()
        })
    }

    /// Cuts a worker off: its session is refused from now on, it cannot
    /// register again under the same name, and the lease of the job it
    /// was running ends now, so that the job is tried again without
    /// waiting for the lease to run out. Returns the job, or `None`
    /// when there is no such worker or it has registered again since.
    pub fn disconnect_worker(&self, id: i64) -> Result<Option<Option<i64>>, Error> {
        self.with(|c| {
            c.transaction(|c| {
                let found = c.execute(
                    "UPDATE workers SET disconnected = true WHERE id = $1 AND NOT replaced",
                    &[id.into()],
                )?;
                if found == 0 {
                    return Ok(None);
                }
                let rows = c.query(
                    "UPDATE jobs SET lease_expires_at = now()
                     WHERE state = 'running' AND worker_id = $1 RETURNING id",
                    &[id.into()],
                )?;
                Ok(Some(rows.first().map(|row| row.int(0)).transpose()?))
            })
        })
    }

    /// Lets a disconnected worker register again. Returns `false` when
    /// there is no such worker or it was not disconnected.
    pub fn reconnect_worker(&self, id: i64) -> Result<bool, Error> {
        self.with(|c| {
            Ok(c.execute(
                "UPDATE workers SET disconnected = false WHERE id = $1 AND disconnected",
                &[id.into()],
            )? > 0)
        })
    }

    /// Whether the worker of this name under this enrolment token was
    /// disconnected. A worker that does not name itself never is.
    pub fn worker_is_disconnected(&self, token_hash: &str, identity: &str) -> Result<bool, Error> {
        if identity.is_empty() {
            return Ok(false);
        }
        self.with(|c| {
            Ok(!c
                .query(
                    "SELECT 1 FROM workers w JOIN worker_tokens t ON t.id = w.token_id
                     WHERE t.token_hash = $1 AND w.identity = $2 AND w.disconnected LIMIT 1",
                    &[token_hash.into(), identity.into()],
                )?
                .is_empty())
        })
    }

    /// Revokes an admin token. Returns `false` when there is no such
    /// token or it was already revoked.
    pub fn revoke_admin_token(&self, id: i64) -> Result<bool, Error> {
        self.with(|c| {
            let changed = c.execute(
                "UPDATE admin_tokens SET revoked = true WHERE id = $1 AND NOT revoked",
                &[id.into()],
            )?;
            Ok(changed > 0)
        })
    }

    /// Revokes a worker enrolment token. Workers that registered with it
    /// are refused from then on. Returns `false` when there is no such
    /// token or it was already revoked.
    pub fn revoke_worker_token(&self, id: i64) -> Result<bool, Error> {
        self.with(|c| {
            let changed = c.execute(
                "UPDATE worker_tokens SET revoked = true WHERE id = $1 AND NOT revoked",
                &[id.into()],
            )?;
            Ok(changed > 0)
        })
    }

    pub fn create_worker_token(
        &self,
        name: &str,
        pool: &str,
        token_hash: &str,
    ) -> Result<i64, Error> {
        self.with(|c| {
            c.query(
                "INSERT INTO worker_tokens (name, pool, token_hash) VALUES ($1, $2, $3) RETURNING id",
                &[name.into(), pool.into(), token_hash.into()],
            )?
            .first()
            .ok_or_else(no_row)?
            .int(0)
        })
    }

    /// Exchanges an enrolment token for a worker record. Returns `None`
    /// when the token is unknown or revoked.
    pub fn register_worker(
        &self,
        token_hash: &str,
        session_hash: &str,
        os: &str,
        arch: &str,
        identity: &str,
    ) -> Result<Option<Worker>, Error> {
        self.with(|c| {
            // A worker that names itself replaces the registration it
            // had under the same token before it started again. A job
            // that registration was running is lost with it: its lease
            // ends now, so that it is tried again without waiting for
            // the lease to run out.
            let rows = c.query(
                "WITH new AS (
                     INSERT INTO workers (token_id, session_hash, pool, os, arch, identity)
                     SELECT id, $2, pool, $3, $4, $5 FROM worker_tokens
                     WHERE token_hash = $1 AND NOT revoked
                     RETURNING id, token_id, pool, os, arch, draining),
                 old AS (
                     UPDATE workers w SET replaced = true FROM new
                     WHERE $5 <> '' AND w.identity = $5 AND w.token_id = new.token_id
                       AND w.id <> new.id AND NOT w.replaced
                     RETURNING w.id),
                 lost AS (
                     UPDATE jobs j SET lease_expires_at = now() FROM old
                     WHERE j.state = 'running' AND j.worker_id = old.id)
                 SELECT id, pool, os, arch, draining FROM new",
                &[
                    token_hash.into(),
                    session_hash.into(),
                    os.into(),
                    arch.into(),
                    identity.into(),
                ],
            )?;
            rows.first().map(worker_from_row).transpose()
        })
    }

    /// Finds the worker a session token belongs to, and notes that it
    /// was seen. A worker whose enrolment token has been revoked is no
    /// longer known.
    pub fn authenticate_worker(&self, session_hash: &str) -> Result<Option<Worker>, Error> {
        self.with(|c| {
            let rows = c.query(
                "UPDATE workers SET last_seen_at = now()
                 WHERE session_hash = $1 AND NOT disconnected
                   AND NOT (SELECT revoked FROM worker_tokens WHERE id = workers.token_id)
                 RETURNING id, pool, os, arch, draining",
                &[session_hash.into()],
            )?;
            rows.first().map(worker_from_row).transpose()
        })
    }

    /// Keeps what a worker said about its machine.
    pub fn set_worker_health(&self, id: i64, health: &str) -> Result<(), Error> {
        self.with(|c| {
            c.execute(
                "UPDATE workers SET health = $2, health_at = now() WHERE id = $1",
                &[id.into(), health.into()],
            )?;
            Ok(())
        })
    }

    /// The queued jobs, counted by the kind of worker they wait for.
    pub fn waiting_jobs(&self) -> Result<Vec<Waiting>, Error> {
        self.with(|c| {
            c.query(
                "SELECT pool, os, arch, count(*),
                        extract(epoch FROM now() - min(created_at))::bigint
                 FROM jobs WHERE state = 'queued'
                 GROUP BY pool, os, arch ORDER BY pool, os, arch",
                &[],
            )?
            .iter()
            .map(|row| {
                Ok(Waiting {
                    pool: row.text(0)?.to_string(),
                    os: row.text(1)?.to_string(),
                    arch: row.text(2)?.to_string(),
                    jobs: row.int(3)?,
                    oldest_seconds: row.int(4)?,
                })
            })
            .collect()
        })
    }

    pub fn database_health(&self) -> Result<DatabaseHealth, Error> {
        self.with(|c| {
            let rows = c.query(
                "SELECT pg_database_size(current_database()),
                        (SELECT count(*) FROM pg_stat_activity
                         WHERE datname = current_database()),
                        current_setting('max_connections')::bigint",
                &[],
            )?;
            let row = rows.first().ok_or_else(no_row)?;
            Ok(DatabaseHealth {
                size_bytes: row.int(0)?,
                connections: row.int(1)?,
                max_connections: row.int(2)?,
            })
        })
    }

    /// Keeps a sample of the system, and forgets those older than the
    /// day the site shows.
    pub fn add_health_sample(&self, sample: &str) -> Result<(), Error> {
        self.with(|c| {
            c.execute(
                "INSERT INTO health_samples (at, sample) VALUES (now(), $1)
                 ON CONFLICT (at) DO NOTHING",
                &[sample.into()],
            )?;
            c.execute(
                "DELETE FROM health_samples WHERE at < now() - interval '25 hours'",
                &[],
            )?;
            Ok(())
        })
    }

    /// The samples kept, oldest first.
    pub fn health_samples(&self) -> Result<Vec<String>, Error> {
        self.with(|c| {
            c.query("SELECT sample FROM health_samples ORDER BY at", &[])?
                .iter()
                .map(|row| Ok(row.text(0)?.to_string()))
                .collect()
        })
    }

    /// Keeps the summary of an hour of the system, and forgets those
    /// older than `kept` seconds.
    pub fn add_health_hour(&self, hour: i64, sample: &str, kept: i64) -> Result<(), Error> {
        self.with(|c| {
            c.execute(
                "INSERT INTO health_hours (hour, sample) VALUES ($1, $2)
                 ON CONFLICT (hour) DO NOTHING",
                &[hour.into(), sample.into()],
            )?;
            c.execute(
                "DELETE FROM health_hours WHERE hour < $1",
                &[(hour - kept).into()],
            )?;
            Ok(())
        })
    }

    /// The summaries of the hours kept, oldest first.
    pub fn health_hours(&self) -> Result<Vec<String>, Error> {
        self.with(|c| {
            c.query("SELECT sample FROM health_hours ORDER BY hour", &[])?
                .iter()
                .map(|row| Ok(row.text(0)?.to_string()))
                .collect()
        })
    }

    /// Keeps one sample of each machine, given as a JSON array of
    /// `[machine, sample]` pairs, and forgets samples older than `kept`
    /// seconds.
    pub fn add_machine_samples(&self, at: i64, pairs: &str, kept: i64) -> Result<(), Error> {
        self.with(|c| {
            c.execute(
                "INSERT INTO machine_samples (machine, at, sample)
                 SELECT pair->>0, $1, pair->>1 FROM json_array_elements($2::json) pair
                 ON CONFLICT (machine, at) DO NOTHING",
                &[at.into(), pairs.into()],
            )?;
            c.execute(
                "DELETE FROM machine_samples WHERE at < $1",
                &[(at - kept).into()],
            )?;
            Ok(())
        })
    }

    /// The samples of one machine, oldest first: when, and the sample.
    pub fn machine_samples(&self, machine: &str) -> Result<Vec<(i64, String)>, Error> {
        self.with(|c| {
            c.query(
                "SELECT at, sample FROM machine_samples WHERE machine = $1 ORDER BY at",
                &[machine.into()],
            )?
            .iter()
            .map(|row| Ok((row.int(0)?, row.text(1)?.to_string())))
            .collect()
        })
    }

    /// The samples of every machine from `from` until before `until`:
    /// the machine and the sample, a machine's together.
    pub fn machine_samples_between(
        &self,
        from: i64,
        until: i64,
    ) -> Result<Vec<(String, String)>, Error> {
        self.with(|c| {
            c.query(
                "SELECT machine, sample FROM machine_samples
                 WHERE at >= $1 AND at < $2 ORDER BY machine, at",
                &[from.into(), until.into()],
            )?
            .iter()
            .map(|row| Ok((row.text(0)?.to_string(), row.text(1)?.to_string())))
            .collect()
        })
    }

    /// Keeps the summary of an hour of each machine, given as a JSON
    /// array of `[machine, sample]` pairs, and forgets those older than
    /// `kept` seconds.
    pub fn add_machine_hours(&self, hour: i64, pairs: &str, kept: i64) -> Result<(), Error> {
        self.with(|c| {
            c.execute(
                "INSERT INTO machine_hours (machine, hour, sample)
                 SELECT pair->>0, $1, pair->>1 FROM json_array_elements($2::json) pair
                 ON CONFLICT (machine, hour) DO NOTHING",
                &[hour.into(), pairs.into()],
            )?;
            c.execute(
                "DELETE FROM machine_hours WHERE hour < $1",
                &[(hour - kept).into()],
            )?;
            Ok(())
        })
    }

    /// The summaries of the hours of one machine, oldest first.
    pub fn machine_hours(&self, machine: &str) -> Result<Vec<(i64, String)>, Error> {
        self.with(|c| {
            c.query(
                "SELECT hour, sample FROM machine_hours WHERE machine = $1 ORDER BY hour",
                &[machine.into()],
            )?
            .iter()
            .map(|row| Ok((row.int(0)?, row.text(1)?.to_string())))
            .collect()
        })
    }

    /// The problems that stand or stood until a moment ago.
    pub fn problem_rows(&self) -> Result<Vec<ProblemRow>, Error> {
        self.with(|c| {
            c.query(
                "SELECT key, about, worker_id, text, first_seen, last_seen,
                        announced_at, reminded_at
                 FROM problems ORDER BY first_seen, key",
                &[],
            )?
            .iter()
            .map(|row| {
                Ok(ProblemRow {
                    key: row.text(0)?.to_string(),
                    about: row.text(1)?.to_string(),
                    worker_id: row.opt_int(2)?,
                    text: row.text(3)?.to_string(),
                    first_seen: row.int(4)?,
                    last_seen: row.int(5)?,
                    announced_at: row.opt_int(6)?,
                    reminded_at: row.opt_int(7)?,
                })
            })
            .collect()
        })
    }

    /// Writes what a look at the problems changed, with the messages
    /// that follow from it, in one transaction: a message is queued if
    /// and only if the change it tells of is kept.
    pub fn apply_alert_changes(&self, now: i64, changes: &AlertChanges) -> Result<(), Error> {
        self.with(|c| {
            c.transaction(|c| {
                for (key, about, worker_id, text) in &changes.seen {
                    c.execute(
                        "INSERT INTO problems (key, about, worker_id, text, first_seen, last_seen)
                         VALUES ($1, $2, $3, $4, $5, $5)
                         ON CONFLICT (key) DO UPDATE
                         SET about = $2, worker_id = $3, text = $4, last_seen = $5",
                        &[
                            key.into(),
                            about.into(),
                            (*worker_id).into(),
                            text.into(),
                            now.into(),
                        ],
                    )?;
                }
                for key in &changes.gone {
                    c.execute("DELETE FROM problems WHERE key = $1", &[key.into()])?;
                }
                for key in &changes.announced {
                    c.execute(
                        "UPDATE problems SET announced_at = $2 WHERE key = $1",
                        &[key.into(), now.into()],
                    )?;
                }
                for key in &changes.reminded {
                    c.execute(
                        "UPDATE problems SET reminded_at = $2 WHERE key = $1",
                        &[key.into(), now.into()],
                    )?;
                }
                for (webhook, body) in &changes.messages {
                    c.execute(
                        "INSERT INTO alert_messages (webhook, body, created_at, next_try_at)
                         VALUES ($1, $2, $3, $3)",
                        &[webhook.into(), body.into(), now.into()],
                    )?;
                }
                Ok(())
            })
        })
    }

    /// The messages that have yet to reach their webhooks, oldest first.
    pub fn alert_messages(&self) -> Result<Vec<AlertMessage>, Error> {
        self.with(|c| {
            c.query(
                "SELECT id, webhook, body, created_at, next_try_at, tries, error
                 FROM alert_messages ORDER BY id LIMIT 1000",
                &[],
            )?
            .iter()
            .map(|row| {
                Ok(AlertMessage {
                    id: row.int(0)?,
                    webhook: row.text(1)?.to_string(),
                    body: row.text(2)?.to_string(),
                    created_at: row.int(3)?,
                    next_try_at: row.int(4)?,
                    tries: row.int(5)?,
                    error: row.text(6)?.to_string(),
                })
            })
            .collect()
        })
    }

    /// Forgets a message: it was delivered, or given up on.
    pub fn drop_alert_message(&self, id: i64) -> Result<(), Error> {
        self.with(|c| {
            c.execute("DELETE FROM alert_messages WHERE id = $1", &[id.into()])?;
            Ok(())
        })
    }

    /// Notes that a message could not be delivered, and when to try again.
    pub fn alert_message_failed(
        &self,
        id: i64,
        next_try_at: i64,
        error: &str,
    ) -> Result<(), Error> {
        self.with(|c| {
            c.execute(
                "UPDATE alert_messages SET tries = tries + 1, next_try_at = $2, error = $3
                 WHERE id = $1",
                &[id.into(), next_try_at.into(), error.into()],
            )?;
            Ok(())
        })
    }

    /// Marks a worker as draining: it is given no more jobs, and is told
    /// to shut down the next time it asks for one. Returns `false` when
    /// there is no such worker. Draining a worker twice is not an error.
    pub fn drain_worker(&self, id: i64) -> Result<bool, Error> {
        self.with(|c| {
            Ok(c.execute(
                "UPDATE workers SET draining = true WHERE id = $1",
                &[id.into()],
            )? > 0)
        })
    }

    /// Every worker whose enrolment token still stands, newest first.
    pub fn workers(&self) -> Result<Vec<WorkerStatus>, Error> {
        self.with(|c| {
            c.query(
                &format!(
                    "SELECT w.id, t.id, t.name, w.pool, w.os, w.arch,
                            to_char(w.registered_at AT TIME ZONE 'UTC', {TIMESTAMP}),
                            to_char(w.last_seen_at AT TIME ZONE 'UTC', {TIMESTAMP}),
                            w.draining,
                            (SELECT max(j.id) FROM jobs j
                             WHERE j.state = 'running' AND j.worker_id = w.id),
                            extract(epoch FROM now() - w.last_seen_at)::bigint,
                            w.replaced, w.health,
                            extract(epoch FROM now() - w.health_at)::bigint,
                            w.identity, w.disconnected
                     FROM workers w JOIN worker_tokens t ON t.id = w.token_id
                     WHERE NOT t.revoked
                     ORDER BY w.id DESC"
                ),
                &[],
            )?
            .iter()
            .map(|row| {
                Ok(WorkerStatus {
                    id: row.int(0)?,
                    token_id: row.int(1)?,
                    token_name: row.text(2)?.to_string(),
                    pool: row.text(3)?.to_string(),
                    os: row.text(4)?.to_string(),
                    arch: row.text(5)?.to_string(),
                    registered_at: row.text(6)?.to_string(),
                    last_seen_at: row.text(7)?.to_string(),
                    draining: row.bool(8)?,
                    job_id: row.opt_int(9)?,
                    silent_seconds: row.int(10)?,
                    replaced: row.bool(11)?,
                    health: row.get(12).map(str::to_string),
                    health_seconds: row.opt_int(13)?,
                    identity: row.text(14)?.to_string(),
                    disconnected: row.bool(15)?,
                })
            })
            .collect()
        })
    }

    pub fn submit_job(
        &self,
        pool: &str,
        os: &str,
        arch: &str,
        description: &str,
        summary: &str,
        origin: &JobOrigin,
    ) -> Result<i64, Error> {
        self.with(|c| {
            c.query(
                "INSERT INTO jobs (pool, os, arch, description, summary,
                                   submitted_by, template, rerun_of, by_reconciler)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) RETURNING id",
                &[
                    pool.into(),
                    os.into(),
                    arch.into(),
                    description.into(),
                    summary.into(),
                    origin.submitted_by.into(),
                    (&origin.template).into(),
                    origin.rerun_of.into(),
                    origin.by_reconciler.into(),
                ],
            )?
            .first()
            .ok_or_else(no_row)?
            .int(0)
        })
    }

    /// Hands the oldest waiting job that fits the worker to it, as a new
    /// attempt with a fresh lease.
    pub fn claim_job(
        &self,
        worker: &Worker,
        lease_seconds: i64,
    ) -> Result<Option<ClaimedJob>, Error> {
        self.with(|c| {
            let rows = c.query(
                "UPDATE jobs SET state = 'running', attempt = attempt + 1, worker_id = $1,
                        lease_expires_at = now() + $2::bigint * interval '1 second',
                        started_at = now(), log_bytes = 0
                 WHERE id = (
                     SELECT id FROM jobs
                     WHERE state = 'queued' AND pool = $3 AND os = $4 AND arch = $5
                       AND not_before <= now()
                       AND NOT EXISTS (SELECT 1 FROM paused_pools WHERE pool = $3)
                     ORDER BY id LIMIT 1
                     FOR UPDATE SKIP LOCKED
                 )
                 RETURNING id, attempt, description",
                &[
                    worker.id.into(),
                    lease_seconds.into(),
                    (&worker.pool).into(),
                    (&worker.os).into(),
                    (&worker.arch).into(),
                ],
            )?;
            rows.first()
                .map(|row| {
                    Ok(ClaimedJob {
                        id: row.int(0)?,
                        attempt: row.int(1)?,
                        description: row.text(2)?.to_string(),
                    })
                })
                .transpose()
        })
    }

    /// Whether the job is running as this attempt on this worker, without
    /// locking it. For calls that only need to check before doing slow
    /// work, such as an artifact upload.
    pub fn job_held_by(&self, job_id: i64, worker_id: i64, attempt: i64) -> Result<bool, Error> {
        self.with(|c| {
            let rows = c.query(
                "SELECT 1 FROM jobs WHERE id = $1 AND state = 'running' AND attempt = $2 AND worker_id = $3",
                &[job_id.into(), attempt.into(), worker_id.into()],
            )?;
            Ok(!rows.is_empty())
        })
    }

    pub fn record_artifact(
        &self,
        job_id: i64,
        attempt: i64,
        artifact: &Artifact,
    ) -> Result<(), Error> {
        self.with(|c| {
            c.execute(
                "INSERT INTO artifacts (job_id, attempt, path, size, sha256) VALUES ($1, $2, $3, $4, $5)
                 ON CONFLICT (job_id, attempt, path) DO UPDATE SET size = excluded.size, sha256 = excluded.sha256",
                &[
                    job_id.into(),
                    attempt.into(),
                    (&artifact.path).into(),
                    artifact.size.into(),
                    (&artifact.sha256).into(),
                ],
            )
            .map(|_| ())
        })
    }

    /// Marks a job for cancellation. A waiting job is finished at once; a
    /// running one is told at its next Report. Returns `false` when there
    /// is no such job.
    pub fn cancel_job(&self, job_id: i64) -> Result<bool, Error> {
        self.with(|c| {
            let changed = c.execute(
                "UPDATE jobs SET
                    cancel_requested = true,
                    state = CASE WHEN state = 'queued' THEN 'finished' ELSE state END,
                    outcome = CASE WHEN state = 'queued' THEN 'cancelled' ELSE outcome END,
                    finished_at = CASE WHEN state = 'queued' THEN now() ELSE finished_at END
                 WHERE id = $1",
                &[job_id.into()],
            )?;
            Ok(changed > 0)
        })
    }

    /// Takes a job that no worker has started out of the queue, as
    /// cancelled. Returns `false`, and changes nothing, when the job has
    /// started or is not there.
    pub fn cancel_queued_job(&self, job_id: i64) -> Result<bool, Error> {
        self.with(|c| {
            let changed = c.execute(
                "UPDATE jobs SET cancel_requested = true, state = 'finished',
                    outcome = 'cancelled', finished_at = now()
                 WHERE id = $1 AND state = 'queued'",
                &[job_id.into()],
            )?;
            Ok(changed > 0)
        })
    }

    /// The state of each of the jobs named that exists: `queued`,
    /// `running` or `finished`. One query, however many jobs.
    pub fn job_states(&self, job_ids: &[i64]) -> Result<BTreeMap<i64, String>, Error> {
        if job_ids.is_empty() {
            return Ok(BTreeMap::new());
        }
        let list = job_ids
            .iter()
            .map(i64::to_string)
            .collect::<Vec<_>>()
            .join(",");
        self.with(|c| {
            c.query(
                "SELECT id, state FROM jobs WHERE id = ANY (string_to_array($1, ',')::bigint[])",
                &[list.as_str().into()],
            )?
            .iter()
            .map(|row| Ok((row.int(0)?, row.text(1)?.to_string())))
            .collect()
        })
    }

    pub fn job_status(&self, job_id: i64) -> Result<Option<JobStatus>, Error> {
        self.with(|c| {
            let rows = c.query(
                &format!(
                    "SELECT id, pool, os, arch, state, outcome, exit_code, message, image_id, attempt,
                            infrastructure_failures, cancel_requested, log_bytes,
                            to_char(created_at AT TIME ZONE 'UTC', {TIMESTAMP}),
                            to_char(started_at AT TIME ZONE 'UTC', {TIMESTAMP}),
                            to_char(finished_at AT TIME ZONE 'UTC', {TIMESTAMP}),
                            submitted_by, template, rerun_of, by_reconciler,
                            (SELECT name FROM admin_tokens WHERE id = jobs.submitted_by)
                     FROM jobs WHERE id = $1"
                ),
                &[job_id.into()],
            )?;
            let Some(row) = rows.first() else {
                return Ok(None);
            };
            let attempt = row.int(9)?;
            let artifacts = c
                .query(
                    "SELECT path, size, sha256 FROM artifacts WHERE job_id = $1 AND attempt = $2 ORDER BY path",
                    &[job_id.into(), attempt.into()],
                )?
                .iter()
                .map(artifact_from_row)
                .collect::<Result<_, _>>()?;
            Ok(Some(JobStatus {
                id: row.int(0)?,
                pool: row.text(1)?.to_string(),
                os: row.text(2)?.to_string(),
                arch: row.text(3)?.to_string(),
                state: row.text(4)?.to_string(),
                outcome: row.get(5).map(str::to_string),
                exit_code: row.opt_int(6)?,
                message: row.text(7)?.to_string(),
                image_id: row.text(8)?.to_string(),
                attempt,
                infrastructure_failures: row.int(10)?,
                cancel_requested: row.bool(11)?,
                log_bytes: row.int(12)?,
                created_at: row.text(13)?.to_string(),
                started_at: row.get(14).map(str::to_string),
                finished_at: row.get(15).map(str::to_string),
                artifacts,
                origin: JobOrigin {
                    submitted_by: row.opt_int(16)?,
                    template: row.text(17)?.to_string(),
                    rerun_of: row.opt_int(18)?,
                    by_reconciler: row.bool(19)?,
                },
                submitted_by_name: row.get(20).map(str::to_string),
            }))
        })
    }

    /// What it takes to run a job again.
    pub fn job_source(&self, job_id: i64) -> Result<Option<JobSource>, Error> {
        self.with(|c| {
            let rows = c.query(
                "SELECT pool, os, arch, description, submitted_by, template, rerun_of,
                        by_reconciler
                 FROM jobs WHERE id = $1",
                &[job_id.into()],
            )?;
            rows.first()
                .map(|row| {
                    Ok(JobSource {
                        pool: row.text(0)?.to_string(),
                        os: row.text(1)?.to_string(),
                        arch: row.text(2)?.to_string(),
                        description: row.text(3)?.to_string(),
                        origin: JobOrigin {
                            submitted_by: row.opt_int(4)?,
                            template: row.text(5)?.to_string(),
                            rerun_of: row.opt_int(6)?,
                            by_reconciler: row.bool(7)?,
                        },
                    })
                })
                .transpose()
        })
    }

    /// Makes every job count as not published when what is published
    /// goes somewhere new. Returns whether it did.
    pub fn publish_destination(&self, destination: &str) -> Result<bool, Error> {
        self.with(|c| {
            c.transaction(|c| {
                let same = c
                    .query("SELECT destination FROM publisher WHERE id = 1", &[])?
                    .first()
                    .map(|row| row.text(0).map(|d| d == destination))
                    .transpose()?;
                if same == Some(true) {
                    return Ok(false);
                }
                c.execute(
                    "INSERT INTO publisher (id, destination) VALUES (1, $1)
                     ON CONFLICT (id) DO UPDATE SET destination = EXCLUDED.destination",
                    &[destination.into()],
                )?;
                c.execute(
                    "UPDATE jobs SET published_change = 0, published_attempt = 0,
                                     published_log_bytes = 0
                     WHERE published_change <> 0",
                    &[],
                )?;
                Ok(true)
            })
        })
    }

    /// The oldest jobs whose latest change is not published. A job that
    /// has only ever been queued has no page of its own, so it is not
    /// among them.
    pub fn unpublished_jobs(&self, limit: i64) -> Result<Vec<UnpublishedJob>, Error> {
        self.with(|c| {
            let rows = c.query(
                &format!(
                    "SELECT j.id, j.pool, j.os, j.arch, j.state, j.outcome, j.exit_code, j.message,
                            j.image_id, j.attempt, j.infrastructure_failures, j.cancel_requested,
                            j.log_bytes,
                            to_char(j.created_at AT TIME ZONE 'UTC', {TIMESTAMP}),
                            to_char(j.started_at AT TIME ZONE 'UTC', {TIMESTAMP}),
                            to_char(j.finished_at AT TIME ZONE 'UTC', {TIMESTAMP}),
                            t.name, j.summary,
                            CASE WHEN j.summary = '' THEN j.description ELSE '' END,
                            j.change, j.published_attempt, j.published_log_bytes,
                            j.submitted_by, j.template, j.rerun_of, j.by_reconciler,
                            (SELECT name FROM admin_tokens WHERE id = j.submitted_by)
                     FROM jobs j
                     LEFT JOIN workers w ON w.id = j.worker_id
                     LEFT JOIN worker_tokens t ON t.id = w.token_id
                     WHERE j.change > j.published_change AND (j.state <> 'queued' OR j.attempt > 0)
                     ORDER BY j.id LIMIT $1"
                ),
                &[limit.into()],
            )?;
            let mut jobs = Vec::new();
            for row in rows.iter() {
                jobs.push(UnpublishedJob {
                    status: JobStatus {
                        id: row.int(0)?,
                        pool: row.text(1)?.to_string(),
                        os: row.text(2)?.to_string(),
                        arch: row.text(3)?.to_string(),
                        state: row.text(4)?.to_string(),
                        outcome: row.get(5).map(str::to_string),
                        exit_code: row.opt_int(6)?,
                        message: row.text(7)?.to_string(),
                        image_id: row.text(8)?.to_string(),
                        attempt: row.int(9)?,
                        infrastructure_failures: row.int(10)?,
                        cancel_requested: row.bool(11)?,
                        log_bytes: row.int(12)?,
                        created_at: row.text(13)?.to_string(),
                        started_at: row.get(14).map(str::to_string),
                        finished_at: row.get(15).map(str::to_string),
                        artifacts: Vec::new(),
                        origin: JobOrigin {
                            submitted_by: row.opt_int(22)?,
                            template: row.text(23)?.to_string(),
                            rerun_of: row.opt_int(24)?,
                            by_reconciler: row.bool(25)?,
                        },
                        submitted_by_name: row.get(26).map(str::to_string),
                    },
                    worker: row.get(16).map(str::to_string),
                    summary: row.text(17)?.to_string(),
                    description: row.text(18)?.to_string(),
                    change: row.int(19)?,
                    published_attempt: row.int(20)?,
                    published_log_bytes: row.int(21)?,
                });
            }
            if jobs.is_empty() {
                return Ok(jobs);
            }
            let ids = jobs
                .iter()
                .map(|job| job.status.id.to_string())
                .collect::<Vec<_>>()
                .join(",");
            let artifacts = c.query(
                "SELECT a.job_id, a.path, a.size, a.sha256
                 FROM artifacts a JOIN jobs j ON j.id = a.job_id AND j.attempt = a.attempt
                 WHERE j.id = ANY (string_to_array($1, ',')::bigint[])
                 ORDER BY a.job_id, a.path",
                &[ids.as_str().into()],
            )?;
            let mut by_job: BTreeMap<i64, Vec<Artifact>> = BTreeMap::new();
            for row in artifacts.iter() {
                by_job.entry(row.int(0)?).or_default().push(Artifact {
                    path: row.text(1)?.to_string(),
                    size: row.int(2)?,
                    sha256: row.text(3)?.to_string(),
                });
            }
            for job in &mut jobs {
                job.status.artifacts = by_job.remove(&job.status.id).unwrap_or_default();
            }
            Ok(jobs)
        })
    }

    /// How many jobs wait to be published.
    pub fn unpublished_job_count(&self) -> Result<i64, Error> {
        self.with(|c| {
            c.query(
                "SELECT count(*) FROM jobs
                 WHERE change > published_change AND (state <> 'queued' OR attempt > 0)",
                &[],
            )?
            .first()
            .ok_or_else(no_row)?
            .int(0)
        })
    }

    /// Records what the publisher published. A job that changed again
    /// while it was being published stays unpublished, because its
    /// count of changes has moved past the one recorded here.
    pub fn jobs_published(&self, jobs: &[PublishedJob]) -> Result<(), Error> {
        if jobs.is_empty() {
            return Ok(());
        }
        let column = |value: fn(&PublishedJob) -> i64| {
            jobs.iter()
                .map(|job| value(job).to_string())
                .collect::<Vec<_>>()
                .join(",")
        };
        let ids = column(|job| job.id);
        let changes = column(|job| job.change);
        let attempts = column(|job| job.attempt);
        let bytes = column(|job| job.log_bytes);
        self.with(|c| {
            c.transaction(|c| {
                c.execute(
                    "UPDATE jobs j
                     SET published_change = v.change, published_attempt = v.attempt,
                         published_log_bytes = v.bytes
                     FROM (SELECT unnest(string_to_array($1, ',')::bigint[]) AS id,
                                  unnest(string_to_array($2, ',')::bigint[]) AS change,
                                  unnest(string_to_array($3, ',')::bigint[]) AS attempt,
                                  unnest(string_to_array($4, ',')::bigint[]) AS bytes) v
                     WHERE j.id = v.id AND j.published_change < v.change",
                    &[
                        ids.as_str().into(),
                        changes.as_str().into(),
                        attempts.as_str().into(),
                        bytes.as_str().into(),
                    ],
                )?;
                for job in jobs {
                    if let Some(summary) = &job.summary {
                        c.execute(
                            "UPDATE jobs SET summary = $2 WHERE id = $1 AND summary = ''",
                            &[job.id.into(), summary.as_str().into()],
                        )?;
                    }
                }
                Ok(())
            })
        })
    }

    /// Jobs in one state for a list: `running` newest first, `queued`
    /// in the order they will be handed out within their pool, and
    /// `finished` latest first.
    pub fn listed_jobs(&self, state: &str, limit: i64) -> Result<Vec<ListedJob>, Error> {
        let order = match state {
            "queued" => "j.id",
            "finished" => "j.finished_at DESC",
            _ => "j.id DESC",
        };
        self.with(|c| {
            c.query(
                &format!(
                    "SELECT j.id, j.pool, j.os, j.arch, j.state, j.outcome, j.attempt,
                            to_char(j.created_at AT TIME ZONE 'UTC', {TIMESTAMP}),
                            to_char(j.started_at AT TIME ZONE 'UTC', {TIMESTAMP}),
                            to_char(j.finished_at AT TIME ZONE 'UTC', {TIMESTAMP}),
                            t.name, j.summary
                     FROM jobs j
                     LEFT JOIN workers w ON w.id = j.worker_id
                     LEFT JOIN worker_tokens t ON t.id = w.token_id
                     WHERE j.state = $1 ORDER BY {order} LIMIT $2"
                ),
                &[state.into(), limit.into()],
            )?
            .iter()
            .map(|row| {
                Ok(ListedJob {
                    id: row.int(0)?,
                    pool: row.text(1)?.to_string(),
                    os: row.text(2)?.to_string(),
                    arch: row.text(3)?.to_string(),
                    state: row.text(4)?.to_string(),
                    outcome: row.get(5).map(str::to_string),
                    attempt: row.int(6)?,
                    created_at: row.text(7)?.to_string(),
                    started_at: row.get(8).map(str::to_string),
                    finished_at: row.get(9).map(str::to_string),
                    worker: row.get(10).map(str::to_string),
                    summary: row.text(11)?.to_string(),
                })
            })
            .collect()
        })
    }

    pub fn job_counts(&self) -> Result<JobCounts, Error> {
        self.with(|c| {
            let rows = c.query(
                &format!(
                    "SELECT (SELECT count(*) FROM jobs WHERE state = 'queued'),
                        (SELECT count(*) FROM jobs WHERE state = 'running'),
                        (SELECT count(*) FROM jobs
                         WHERE state = 'finished' AND finished_at > now() - interval '1 day'),
                        (SELECT to_char(min(created_at) AT TIME ZONE 'UTC', {TIMESTAMP})
                         FROM jobs WHERE state = 'queued')"
                ),
                &[],
            )?;
            let row = rows.first().ok_or_else(no_row)?;
            Ok(JobCounts {
                queued: row.int(0)?,
                running: row.int(1)?,
                finished_last_day: row.int(2)?,
                oldest_queued_at: row.get(3).map(str::to_string),
            })
        })
    }

    /// The version and rebuild counter of every build each stage of a
    /// repository lists: stage, architecture, package, then the two
    /// joined by a dash.
    pub fn stage_versions(
        &self,
        repository: &str,
    ) -> Result<Vec<(String, String, String, String)>, Error> {
        self.with(|c| {
            c.query(
                "SELECT stage, arch, package, version || '-' || revision
                 FROM repository_stage_builds WHERE repository = $1",
                &[repository.into()],
            )?
            .iter()
            .map(|row| {
                Ok((
                    row.text(0)?.to_string(),
                    row.text(1)?.to_string(),
                    row.text(2)?.to_string(),
                    row.text(3)?.to_string(),
                ))
            })
            .collect()
        })
    }

    /// Gives every running job a fresh lease. Called at start-up, so that
    /// time the coordinator spent down is not counted against workers
    /// that could not reach it.
    pub fn extend_all_leases(&self, lease_seconds: i64) -> Result<u64, Error> {
        self.with(|c| {
            c.execute(
                "UPDATE jobs SET lease_expires_at = now() + $1::bigint * interval '1 second'
                 WHERE state = 'running'",
                &[lease_seconds.into()],
            )
        })
    }

    /// Finds running jobs whose worker has stopped reporting and counts
    /// an infrastructure failure against each.
    pub fn expire_leases(
        &self,
        max_failures: i64,
        backoff_seconds: i64,
    ) -> Result<Vec<(i64, Requeue)>, Error> {
        self.with(|c| {
            c.transaction(|c| {
                let expired = c.query(
                    "SELECT id, infrastructure_failures FROM jobs
                     WHERE state = 'running' AND lease_expires_at < now()
                     FOR UPDATE SKIP LOCKED",
                    &[],
                )?;
                let mut results = Vec::new();
                for row in expired.iter() {
                    let id = row.int(0)?;
                    let failures = row.int(1)?;
                    let result = infrastructure_failure(
                        c,
                        id,
                        failures,
                        "the worker stopped reporting",
                        "",
                        max_failures,
                        backoff_seconds,
                    )?;
                    results.push((id, result));
                }
                Ok(results)
            })
        })
    }
}

/// Reads the parts of a job row that decide what a call may do, and
/// locks the row until the transaction ends.
pub fn lock_job(c: &mut Connection, job_id: i64) -> Result<Option<JobLock>, Error> {
    let rows = c.query(
        "SELECT state, attempt, worker_id, cancel_requested, log_bytes, infrastructure_failures
         FROM jobs WHERE id = $1 FOR UPDATE",
        &[job_id.into()],
    )?;
    rows.first()
        .map(|row| {
            Ok(JobLock {
                state: row.text(0)?.to_string(),
                attempt: row.int(1)?,
                worker_id: row.opt_int(2)?,
                cancel_requested: row.bool(3)?,
                log_bytes: row.int(4)?,
                infrastructure_failures: row.int(5)?,
            })
        })
        .transpose()
}

/// Renews a job's lease and records how much log has been stored.
pub fn renew_lease(
    c: &mut Connection,
    job_id: i64,
    log_bytes: i64,
    lease_seconds: i64,
) -> Result<(), Error> {
    c.execute(
        "UPDATE jobs SET lease_expires_at = now() + $2::bigint * interval '1 second', log_bytes = $3
         WHERE id = $1",
        &[job_id.into(), lease_seconds.into(), log_bytes.into()],
    )
    .map(|_| ())
}

pub fn finish_job(
    c: &mut Connection,
    job_id: i64,
    outcome: Outcome,
    exit_code: Option<i64>,
    message: &str,
    image_id: &str,
) -> Result<(), Error> {
    c.execute(
        "UPDATE jobs SET state = 'finished', outcome = $2, exit_code = $3, message = $4, image_id = $5,
                finished_at = now(), lease_expires_at = NULL
         WHERE id = $1",
        &[
            job_id.into(),
            outcome.as_str().into(),
            exit_code.into(),
            message.into(),
            image_id.into(),
        ],
    )
    .map(|_| ())
}

/// Counts an infrastructure failure against a job the caller has locked.
/// The job goes back in the queue with a growing delay, until it has
/// failed this way `max_failures` times.
pub fn infrastructure_failure(
    c: &mut Connection,
    job_id: i64,
    failures_so_far: i64,
    message: &str,
    image_id: &str,
    max_failures: i64,
    backoff_seconds: i64,
) -> Result<Requeue, Error> {
    let failures = failures_so_far + 1;
    if failures >= max_failures {
        c.execute(
            "UPDATE jobs SET infrastructure_failures = $2 WHERE id = $1",
            &[job_id.into(), failures.into()],
        )?;
        finish_job(
            c,
            job_id,
            Outcome::InfrastructureFailure,
            None,
            message,
            image_id,
        )?;
        return Ok(Requeue::GaveUp);
    }
    // 1x, 2x, 4x the base delay, and so on.
    let delay = backoff_seconds.saturating_mul(1i64 << (failures - 1).min(20));
    c.execute(
        "UPDATE jobs SET state = 'queued', worker_id = NULL, lease_expires_at = NULL,
                infrastructure_failures = $2, message = $3,
                not_before = now() + $4::bigint * interval '1 second'
         WHERE id = $1",
        &[job_id.into(), failures.into(), message.into(), delay.into()],
    )?;
    Ok(Requeue::Requeued)
}

pub fn artifacts_of(c: &mut Connection, job_id: i64, attempt: i64) -> Result<Vec<Artifact>, Error> {
    c.query(
        "SELECT path, size, sha256 FROM artifacts WHERE job_id = $1 AND attempt = $2 ORDER BY path",
        &[job_id.into(), attempt.into()],
    )?
    .iter()
    .map(artifact_from_row)
    .collect()
}

fn artifact_from_row(row: &Row) -> Result<Artifact, Error> {
    Ok(Artifact {
        path: row.text(0)?.to_string(),
        size: row.int(1)?,
        sha256: row.text(2)?.to_string(),
    })
}

/// The columns of a stored build, from a table named `b`.
const BUILD_COLUMNS: &str = "b.package, b.arch, b.version, b.revision, b.job_id, b.attempt,
    to_char(b.published_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"'), b.built_against";

fn published_build_from_row(row: &Row) -> Result<PublishedBuild, Error> {
    Ok(PublishedBuild {
        package: row.text(0)?.to_string(),
        arch: row.text(1)?.to_string(),
        version: row.text(2)?.to_string(),
        revision: row.int(3)?,
        job_id: row.int(4)?,
        attempt: row.int(5)?,
        published_at: row.text(6)?.to_string(),
        built_against: row.get(7).map(str::to_string),
    })
}

fn stage_from_text(text: &str) -> Result<Stage, Error> {
    Stage::parse(text).ok_or_else(|| Error::Protocol("a stage has an unknown name".to_string()))
}

/// A promotion's record, with how many builds its list holds and how
/// many of them are no longer stored.
const PROMOTION_SELECT: &str = "SELECT r.id, r.rosdistro, r.stage, r.kind, r.admin, r.set_back_to,
        r.summary, to_char(r.created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"'),
        (SELECT count(*) FROM promotion_builds p WHERE p.promotion = r.id),
        (SELECT count(*) FROM promotion_builds p WHERE p.promotion = r.id AND NOT EXISTS
            (SELECT 1 FROM repository_builds b
             WHERE b.repository = p.repository AND b.package = p.package AND b.arch = p.arch
               AND b.version = p.version AND b.revision = p.revision))
    FROM promotions r";

fn promotion_from_row(row: &Row) -> Result<Promotion, Error> {
    Ok(Promotion {
        id: row.int(0)?,
        rosdistro: row.text(1)?.to_string(),
        stage: row.text(2)?.to_string(),
        kind: row.text(3)?.to_string(),
        admin: row.text(4)?.to_string(),
        set_back_to: row.opt_int(5)?,
        summary: row.text(6)?.to_string(),
        created_at: row.text(7)?.to_string(),
        builds: row.int(8)?,
        missing: row.int(9)?,
    })
}

fn archived_release_from_row(row: &Row) -> Result<ArchivedRelease, Error> {
    Ok(ArchivedRelease {
        rosdistro: row.text(0)?.to_string(),
        repository: row.text(1)?.to_string(),
        version: row.text(2)?.to_string(),
        commit: row.text(3)?.to_string(),
        sha256: row.text(4)?.to_string(),
        record: row.text(5)?.to_string(),
    })
}

fn worker_from_row(row: &Row) -> Result<Worker, Error> {
    Ok(Worker {
        id: row.int(0)?,
        pool: row.text(1)?.to_string(),
        os: row.text(2)?.to_string(),
        arch: row.text(3)?.to_string(),
        draining: row.bool(4)?,
    })
}

fn admin_token_from_row(row: &Row) -> Result<AdminToken, Error> {
    let list = |text: &str| text.split_whitespace().map(str::to_string).collect();
    Ok(AdminToken {
        id: row.int(0)?,
        name: row.text(1)?.to_string(),
        class: row.text(2)?.to_string(),
        pools: list(row.text(3)?),
        templates: list(row.text(4)?),
        revoked: row.bool(5)?,
        created_at: row.text(6)?.to_string(),
    })
}

/// Something still to be said on a forge: the run, its state, the
/// change, its repository and the commit that was tested.
pub type CiReportDue = (i64, String, i64, String, String);

/// A change as CI keeps it: a pull request, or a branch or commit that
/// a person named.
#[derive(Debug, Clone)]
pub struct CiChange {
    pub id: i64,
    pub repository: String,
    /// The git ref its head is read from, or the commit itself.
    pub git_ref: String,
    pub number: Option<i64>,
    pub head: String,
    pub title: String,
    pub author: String,
    pub url: String,
    pub state: String,
    /// The branch it is to be merged into, where a forge said.
    pub base: String,
    pub description: String,
    pub draft: bool,
    /// Whether a forge adapter found it; such a change is run by itself.
    pub watched: bool,
    pub definition: String,
    /// Whether something happened to it that no run has tested yet.
    pub dirty: bool,
    /// Whether the settling time has passed since the last thing that
    /// happened to it.
    pub settled: bool,
    /// Why it is not run, or nothing.
    pub blocked: String,
    /// The commit and reason that were last said on the forge about
    /// its not being run.
    pub blocked_reported: String,
    /// What the last run that was queued for it tested: its members,
    /// each at its commit. The same again needs no new run.
    pub tested: String,
}

/// One test of a set of changes.
#[derive(Debug, Clone)]
pub struct CiRun {
    pub id: i64,
    pub definition: String,
    pub state: String,
    pub reason: String,
    pub requested_by: String,
    pub requested_by_token: Option<i64>,
    pub rerun_of: Option<i64>,
    pub created_at: String,
    pub finished_at: Option<String>,
}

const CI_RUN_SELECT: &str = "SELECT id, definition, state, reason, requested_by,
    requested_by_token, rerun_of,
    to_char(created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"'),
    to_char(finished_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"') FROM ci_runs";

fn ci_run_from_row(row: &Row) -> Result<CiRun, Error> {
    Ok(CiRun {
        id: row.int(0)?,
        definition: row.text(1)?.to_string(),
        state: row.text(2)?.to_string(),
        reason: row.text(3)?.to_string(),
        requested_by: row.text(4)?.to_string(),
        requested_by_token: row.opt_int(5)?,
        rerun_of: row.opt_int(6)?,
        created_at: row.text(7)?.to_string(),
        finished_at: row.get(8).map(str::to_string),
    })
}

const CI_CHANGE_SELECT: &str =
    "SELECT c.id, c.repository, c.ref, c.number, c.head, c.title, c.author, c.url, c.state,
            c.base, c.description, c.draft, c.watched, c.definition, c.dirty,
            coalesce(c.event_at <= now() - $1::bigint * interval '1 second', true),
            c.blocked, c.blocked_reported, c.tested
     FROM ci_changes c";

fn ci_change_from_row(row: &Row) -> Result<CiChange, Error> {
    Ok(CiChange {
        id: row.int(0)?,
        repository: row.text(1)?.to_string(),
        git_ref: row.text(2)?.to_string(),
        number: row.opt_int(3)?,
        head: row.text(4)?.to_string(),
        title: row.text(5)?.to_string(),
        author: row.text(6)?.to_string(),
        url: row.text(7)?.to_string(),
        state: row.text(8)?.to_string(),
        base: row.text(9)?.to_string(),
        description: row.text(10)?.to_string(),
        draft: row.bool(11)?,
        watched: row.bool(12)?,
        definition: row.text(13)?.to_string(),
        dirty: row.bool(14)?,
        settled: row.bool(15)?,
        blocked: row.text(16)?.to_string(),
        blocked_reported: row.text(17)?.to_string(),
        tested: row.text(18)?.to_string(),
    })
}

const REPOSITORY_SELECT: &str = "SELECT name, format, suite, version_suffix, architectures,
    source_arch, served_as, release FROM repositories";

fn repository_from_row(row: &Row) -> Result<Repository, Error> {
    Ok(Repository {
        name: row.text(0)?.to_string(),
        format: Format::parse(row.text(1)?)
            .ok_or_else(|| Error::Protocol("a repository has an unknown format".to_string()))?,
        suite: row.text(2)?.to_string(),
        version_suffix: row.text(3)?.to_string(),
        architectures: row.text(4)?.split(' ').map(str::to_string).collect(),
        source_arch: row.text(5)?.to_string(),
        served_as: row.text(6)?.to_string(),
        release: row.text(7)?.to_string(),
    })
}

fn no_row() -> Error {
    Error::Protocol("a statement that must return a row returned none".to_string())
}

fn migrate(c: &mut Connection) -> Result<(), Error> {
    c.batch("CREATE TABLE IF NOT EXISTS schema_migrations (version bigint PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())")?;
    let applied = c
        .query(
            "SELECT coalesce(max(version), 0) FROM schema_migrations",
            &[],
        )?
        .first()
        .ok_or_else(no_row)?
        .int(0)?;
    if applied > MIGRATIONS.len() as i64 {
        return Err(Error::Config(format!(
            "the database schema is at version {applied}, newer than this coordinator understands ({})",
            MIGRATIONS.len()
        )));
    }
    for (index, sql) in MIGRATIONS.iter().enumerate() {
        let version = index as i64 + 1;
        if version <= applied {
            continue;
        }
        c.transaction(|c| {
            c.batch(sql)?;
            c.execute(
                "INSERT INTO schema_migrations (version) VALUES ($1)",
                &[Param::Int(version)],
            )?;
            Ok::<(), Error>(())
        })?;
        eprintln!("applied schema migration {version}");
    }
    Ok(())
}
