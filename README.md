# buildsystem

An experimental build system for ROS 2: one system for both continuous
integration and package builds.

**This is a test project. It is not an official ROS project, and nothing here
is connected to the ROS build farm or to any official ROS infrastructure.**

## Rules for the code

- Written in Rust.
- No third-party crates, with one exception: `rustls` for TLS, with `ring`, the
  cryptography provider it is built with, also used for hashing, and
  `webpki-roots`, the public certificate authorities as data.
- No shelling out to other programs, and no FFI, where it can be avoided.
  Docker and Podman are reached through their HTTP API.

## What is here

| Crate | What it is |
|---|---|
| `crates/crypto` | Hashing, Ed25519 signatures and random numbers (from `ring`), base64 and hex |
| `crates/openpgp` | OpenPGP signatures over repository indexes: the public key, detached and cleartext signatures |
| `crates/json` | JSON parser and serializer |
| `crates/tar` | tar archive reader and writer |
| `crates/http` | HTTP/1.1 client and server over any byte stream |
| `crates/net` | URLs, TCP connections and TLS (the only crate that uses rustls) |
| `crates/s3` | Writes objects to storage that speaks the S3 API, with AWS Signature Version 4 |
| `crates/health` | Samples the disks, memory and load of the machine a program runs on |
| `crates/container` | Client for the Docker and Podman HTTP API, over a Unix socket or a Windows named pipe |
| `crates/postgres` | PostgreSQL client: wire protocol, SCRAM-SHA-256 login, parameterised queries |
| `crates/protocol` | What the coordinator and its workers say to each other |
| `crates/coordinator` | The coordinator, `ci-coordinator`: the job queue, the worker and admin APIs, and the package repositories |
| `crates/worker` | The worker, `ci-worker` |
| `crates/admin` | The administrator's tool, `ci-admin` |
| `crates/e2e` | End-to-end tests of all of the above together |
| `site/` | The site: static pages that show what the coordinator publishes |
| `crates/scale` | The scale test's tool, `ci-scale`: a made-up ROS distribution and stand-in workers whose jobs finish at once |

## Running it

The system is a PostgreSQL database, one coordinator and any number of workers.
Each worker needs a container runtime (Docker or Podman) on its machine.

```
# The coordinator. On its first start it writes the first admin token to
# the file admin-token in the data directory, readable only by its user.
export CI_DATABASE_URL=postgres://user:password@localhost/ros2ci
ci-coordinator --data-dir /var/lib/ros2ci \
    --tls-cert server.pem --tls-key server.key

# The admin tool needs an admin token.
export CI_ADMIN_TOKEN_FILE=/var/lib/ros2ci/admin-token

# A token for a worker. The pool is fixed by the token.
ci-admin create-worker-token --name "builder 1" --pool release > token

# A worker, on any machine that can reach the coordinator.
ci-worker work --coordinator https://coordinator.example:8443 \
    --token-file token --ca-file ca.pem --work-dir /var/lib/ros2ci-worker

# A job.
ci-admin submit --pool release --os linux --arch amd64 --job job.json --wait
```

To run all of this in containers, see [deploy/README.md](deploy/README.md).

Without `--tls-cert` and `--tls-key` the worker API is plain HTTP, which is
only for running everything on one machine.

Every call to the admin API needs a token, and the class of the token
decides what it may do; see [Control](#control). `ci-admin create-token`
issues more, so each person or service can have its own, and
`ci-admin revoke-admin-token` takes one away. The admin API listens on its
own address, `127.0.0.1` by default. To reach it from other machines, give
it `--admin-listen` and a certificate with `--admin-tls-cert` and
`--admin-tls-key`. If every admin token is lost or revoked, revoke them all
in the database and restart the coordinator: it writes a new first token
when no usable one exists.

How it behaves:

- **Workers connect out.** The coordinator never opens a connection to a
  worker. Workers ask for work every few seconds.
- **Leases.** A job belongs to its worker only while the worker keeps
  reporting. If the reports stop, the job is given to another worker as a new
  attempt, and anything the first worker says afterwards is refused.
- **Retries.** A failure outside the job (a lost worker, an image that will
  not pull, an input that will not download) is retried with a growing delay,
  up to a limit. A failure of the job itself is final.
- **Restarts.** The coordinator keeps nothing in memory. Stopping and starting
  it delays jobs but loses nothing, and running jobs carry on.
- **One coordinator.** A second coordinator pointed at the same database
  refuses to start.
- **Alerts.** Given a webhook, the coordinator tells it when something is
  wrong and when it is right again; see
  [Alerts and history](#alerts-and-history).
- **Draining.** `ci-admin drain-worker <worker-id>` stops a worker cleanly:
  it finishes the job it is running, is given no more, and exits
  with status 0. `ci-admin list-workers` shows the worker ids. A worker that
  is started again registers as a new worker and takes jobs as usual; to keep
  a machine out, disconnect it (see [Control](#control)) or revoke its token.

A worker can also run a single job with no coordinator:

```
ci-worker run-job --job job.json --work-dir work
```

It leaves `log.txt`, `outcome.json` and the job's outputs (under `out/`) in the
work directory.

### The job description

```json
{
  "image": "docker.io/library/alpine:3.20",
  "command": ["sh", "-c", "cat /job/in/hello.txt > /job/out/copy.txt"],
  "environment": {"NAME": "value"},
  "parameters": {"anything": "the job needs"},
  "inputs": [{"name": "hello.txt", "url": "https://example.com/hello.txt"}],
  "timeout_seconds": 600,
  "shared_memory_mb": 2048
}
```

`shared_memory_mb` is optional. It is the size of `/dev/shm` in a Linux
container, which is 64 MiB without it. That is too little for some of what
gets tested: shared-memory transports, and tracing buffers, which are per
CPU and so grow with the worker. Windows containers have no `/dev/shm`, and
the member is ignored there.

### Images

A job names its image in one of two ways.

A **reference** is something a registry can supply:

```json
"image": "registry.example/core@sha256:0123..."
```

A **build definition** is the recipe itself: a build context (a tar archive
holding the build file and what it copies in) and the build file's path in it.

```json
"image": {"build": {"context": "stored:ubuntu-noble.tar", "build_file": "Dockerfile"}}
```

A worker that has not built that recipe yet builds it and keeps the result, so
no registry is needed. The image is kept under a name made from the context's
hash, the build file's path and a `generation` number, so the same recipe is
built once per worker and a changed recipe is a new image. Raising
`generation` forces a rebuild of an unchanged recipe.

An **image build job** builds the image and does nothing else:

```json
{
  "kind": "image_build",
  "image": {"build": {"context": "stored:ubuntu-noble.tar", "build_file": "Dockerfile"}},
  "timeout_seconds": 3600
}
```

If the build file fails, an image build job is a build failure. A job that
only needed the image to run in counts it as an infrastructure failure and is
retried.

### Stored files

An administrator can store files on the coordinator, and jobs read them as
`stored:<name>`, as an input or as a build context:

```
ci-admin store-context ubuntu-noble.tar images/ubuntu-noble
ci-admin store-file license.dat /path/to/license.dat
```

Only the worker running a job that names a stored file can download it, and
only while it runs that job. That is what keeps a private file, such as a
license, to the jobs it was given to. A job reads whatever is stored when it
runs, so replacing a file takes effect at once.

A build can print what it reads. `ci-admin store-file <name> <file> --private`
marks a file as private, and the log of a job that reads a private file is
never published to the site (see below). `ci-admin list-files` shows which
files are private.

### The contract between the worker and a job

- **Job directory.** `/job` on Linux and `C:\job` on Windows, also given in the
  `CI_JOB_DIR` environment variable.
- **Parameters.** `params.json` in the job directory.
- **Inputs.** Files in the `in` subdirectory. The worker downloads them from
  `http://` or `https://` URLs, or from the coordinator for `stored:` names.
  `file://` URLs are accepted only by `run-job`.
- **Outputs.** Whatever the job writes to the `out` subdirectory is copied out
  when it finishes, whether it passed or failed.
- **Exit code.** Zero is success. 75 means an infrastructure problem that was
  not the fault of the code being built. Anything else is a build failure.

Files go in and out through the container runtime's API. Nothing is mounted
from the host, so the worker can itself run in a container.

### Package repositories

The coordinator keeps apt and RPM repositories under `repos` in its data
directory and writes and signs their indexes itself. The key is made
with `ci-admin generate-signing-key` and given to the coordinator as
`--signing-key`; it never reaches a worker. `--repo-listen` serves the
repositories read-only.

A repository has three stages, as the ROS repositories do. Each is a
whole signed repository of its own, at `<name>/building`,
`<name>/testing` and `<name>/main`:

A repository is for one release of an operating system, and several
are served under one name, as the repositories of the existing build
farm are. `--served-as` gives that name; without it a repository is
served under its own.

| | Created as | Where a client reads its testing stage |
|---|---|---|
| apt | `--name ubuntu-resolute --served-as ubuntu --suite resolute` | `ubuntu/testing`, suite `resolute` |
| apt | `--name ubuntu-noble --served-as ubuntu --suite noble` | `ubuntu/testing`, suite `noble` |
| RPM | `--name rhel-10 --served-as rhel --release 10` | `rhel/testing/10/x86_64` |
| RPM | `--name rhel-9 --served-as rhel --release 9` | `rhel/testing/9/x86_64` |

The apt repositories under one name are the suites of one repository to
a client: each has its own index under `dists/<suite>` in every stage,
and they share the pool, where the version suffix in a build's
directory tells their files apart. Each must therefore have a suite and
a version suffix of its own. The RPM repositories under one name each
have the directory `--release` names in every stage, with an index and
a key of their own. What is served under one name is of one format.
Inside the build system each is still a repository of its own, with its
own stages, builds and rebuild counters, and a target names the one it
builds for; only where they are served is shared.

| Stage | What it lists | Who reads it | What changes it |
|---|---|---|---|
| building | Every build, as soon as it is published | Package builds, and nothing else | Every publish |
| testing | The last consistent set of builds of a target that passed its health gate | Other jobs that install ROS packages, and people who test | The reconciler, when the target has no build queued or running |
| main | What users install | Users and mirrors | `ci-admin promote` |

Publishing is a step of its own, after a build:

```
ci-admin create-repository --name rolling-resolute --format apt --suite resolute \
    --version-suffix resolute --architectures amd64,arm64 --source-arch amd64
ci-admin next-revision --repository rolling-resolute --package ament_package --version 0.19.1
ci-admin submit --pool release --os linux --arch amd64 --job job.json --wait
ci-admin publish --repository rolling-resolute --job 7 --package ament_package \
    --version 0.19.1 --revision 1 --name ros-rolling-ament-package --built-against none
ci-admin repository rolling-resolute --stage testing
ci-admin promote                # shows what would change in main, and asks
ci-admin promotions             # the records of main
ci-admin promote --to 12        # sets main back to what record 12 left
```

- **A stage is a list, not a copy.** The files of a build are stored
  once, under the repository's own directory. Each stage lists one build
  for each package and architecture and has its own index, in its own
  directory, which reaches the files through a link. Moving a build on
  to the next stage changes a list and writes an index.
- **Each build has a directory.** `pool/<arch>/<package>/<version>/` for
  apt, `<arch>/Packages/<package>/<version>/` for RPM, the version with
  its rebuild counter. Two builds of a package are stored side by side
  for as long as different stages list them.
- **When files are removed.** When no stage lists their build and none of
  the last records of main does (`--main-records-kept`, 3 unless set),
  and only after every index that named them has been written again.
- **What a build was built against** is recorded with it: the build of
  each ROS package it depends on that the building index listed when the
  build was queued. The reconciler records it; `ci-admin publish` takes
  it as `--built-against`. A build that does not say is never promoted.
- **Main.** `ci-admin promote` makes main list what testing lists, on
  every target of a distribution together, and on no other
  distribution's; `--rosdistro` says which when there are several. It shows what would be
  added, updated and removed, and does it only when told to, and only if
  neither testing nor main changed since it was shown. Each promotion is
  recorded with who made it and the list it left. `--to` sets main back
  to an earlier record, which is itself recorded. A record is of one
  distribution's main, and another's cannot be set back to it.

- **The rebuild counter.** `next-revision` hands out 1 for the first build
  of a version of a package and one more each time after. The build is
  given it as its revision, and the package's version ends in it
  (`0.19.1-1resolute`, `0.19.1-1.el10`). A counter is never handed out
  twice, so a rebuild always sorts above what it replaces.
- **What a job says is checked.** A package build describes its packages
  in `repo-metadata.json`, in the words of the distribution's own tools.
  A publish names the packages the build was for. A package with another
  name, another version or another architecture is refused, and every
  path, size and hash in the index is the coordinator's own.
- **What is signed.** The top of each index (`InRelease` and
  `Release.gpg` for apt, `repomd.xml.asc` for RPM), which names the files
  under it by hash. Packages are not signed one by one. This is how the
  ROS repositories are set up, and clients are configured the same way
  (for dnf: `repo_gpgcheck=1`, `gpgcheck=0`).
- **Nothing is compressed.** There is no compressor in this code. apt
  and dnf both read the plain index files.
- **The index is written after the change, not as part of it.** A
  publish puts the files in place and records the build; the stage is
  then marked, and its index is written from the database: at once by
  `ci-admin publish` and `ci-admin promote`, and once a step by the
  reconciler, for however many builds it published. Writing an index
  costs as much as the stage is large. A coordinator that stopped in
  between writes the index when it starts. A reader of a stage sees the
  list before a change or the list after it, never a mixture.
- **A repository from before there were stages** becomes its own building
  stage when the coordinator is upgraded: its files stay where they are,
  the index at its root is removed, and the three stages are written at
  start. Clients and the reconciler's `repository_url` must then name
  `<name>/building` (or another stage), not `<name>`.
- **Old index files.** The parts of the index are named by their hash, so
  a client that read the top a moment before a change still finds what
  it names. Superseded parts are kept for an hour, and at most twelve of
  them in a directory, the newest; a large rebuild would otherwise leave
  a copy of the whole index for each of its steps.

#### Repositories in the store

With `--publish-stages`, the coordinator also keeps a copy of the stages
it names in the store the site is published to (see "The site" below),
so that apt and dnf clients read them where they read the site and never
reach the coordinator:

```
ci-coordinator ... --publish-url https://store.example/bucket/folder \
    --signing-key signing-key --publish-stages building,testing,main
```

Each stage is a whole repository at `repos/<name>/<stage>` below the
bucket or folder. A client is set up with that address and the key at
`repos/<name>/<stage>/key.asc`; the Distribution page of the site shows
the lines for apt and for dnf.

- **Why each stage has its own copy of the packages.** The store has no
  links: every file a client asks for has to be an object at the address
  the index gives. A build that three stages list is therefore stored
  three times. The second and third are copies made inside the store,
  which sends nothing; only the first is uploaded.
- **The order.** The store replaces one object at a time, so a change to
  a stage is stored in the order a client reads it backwards: the package
  files, then the parts of the index that are named by their hash, then
  the signed top. Until the top is replaced a client sees the stage as it
  was, and everything the old top names is still there. From then on it
  sees the new one, and everything that names is there already.
  A top and its signature are stored one directly after the other.
- **What is removed, and when.** After the top is replaced. A part of the
  index that the disk no longer holds is removed from the store too: the
  disk keeps superseded parts for an hour. A package file is removed an
  hour after its stage stopped listing it (`--superseded-kept-seconds`).
- **What readers may keep.** Package files and the parts of the index
  named by their hash never change and say so
  (`max-age=31536000, immutable`). Everything that changes under its
  name says `no-cache`, so a CDN asks the store each time whether it has
  changed. A copy kept for even a few seconds would show a build an index
  from before the build it depends on was published.
- **Builds that read the store.** If `building` is in the list and the
  reconciler's `repository_url` names the store's address, nothing is
  queued until the store has the building stage the build was queued
  against: a step of the reconciler that cannot store it stops there and
  is tried again. If `building` is not in the list, a store that fails
  holds nothing up; the stages are stored when it works again, and the
  site says in the meantime that publishing fails.
- **Only what changed is sent.** The coordinator records in its database
  what the store holds of each stage, and asks the store for nothing. If
  `--publish-url` names another place than before, every stage is stored
  there from the start. If objects are removed from the store by hand,
  the coordinator does not know; start it once with another
  `--publish-url`, or remove the rows of `repository_objects`.
- **Signed apart.** An apt client reads `InRelease`, which is one file.
  `Release` with `Release.gpg`, and `repomd.xml` with `repomd.xml.asc`,
  are two files each, and no store replaces two files together. A client
  that reads one of a pair before a change and the other after it finds
  that the signature does not fit, refuses the index, and has to ask
  again. This is so for any RPM repository that changes while it is read,
  on disk as well; the stages people install from change seldom. The
  job scripts in the configuration try `dnf` again when it fails, which
  is what a build that reads a busy building stage needs.
- **`--repo-listen` is unchanged.** It serves the same stages from the
  disk and can be used beside the store or without it.

What was tested, on one machine with Garage as the store and a small
server in front of it where a CDN would be (2026-12-09):

| Test | Result |
|---|---|
| The reconciler built 5 real packages in a chain of 4 levels for Ubuntu 26.04 and for RHEL 10, each build reading the building stage from the store's address | All 10 builds passed |
| apt on Ubuntu 26.04 and dnf on AlmaLinux 10, set up with the lines the site shows, installing from main at the store's address | 5 and 9 packages installed; apt with another key refused the repository |
| A reader of all six stages through that run, checking each signed top, every part it names and every package file: 31,752 tops, 109,620 files | No fault; every request answered 200 |
| The same reader, on a sample of 30 files a stage, at scale: 200 stand-in packages on five targets in three repositories, through a full build, a promotion of main, a rebuild of everything, a second promotion and setting main back; 267 changes of a top, 206,367 requests | No fault; every request answered 200 |
| Copies inside the store when testing and main took the builds in, in that run | 6,681 files uploaded and 13,362 copied; 1,400 copies took 2.5 s |
| Builds that a stage stopped listing, in that run | 3,281 files a stage, kept in the store for the hour and still answered |
| The full build at scale without and with every stage stored | 225 s and 256 s |
| The pairs signed apart | 2 of 31,752 reads did not fit in the real run, 8 of 10,395 at scale |
| Real dnf on AlmaLinux 10 reading the building stage at scale through a full build and a rebuild of everything, from the store and from `--repo-listen` in turn | From the store 3 of 1,490 reads failed, and each passed when tried again at once; from the disk none of 1,490 |
| The same after each signature was stored directly before its file, where before all signatures of a repository went first | None of 1,777 reads failed from the store, none from the disk |
| Real apt on Ubuntu 26.04 in the same two runs | None of 9,151 reads failed from the store, none from the disk |
| The lines the Distribution page shows, run word for word in fresh Ubuntu 26.04 and AlmaLinux 10 containers | Both repositories read; a package installed with dnf |

Not tested: a real CDN, a store
other than Garage, a store far away, and repositories of real size (the
Rolling repository for Ubuntu is about 46 GB for two architectures, so
three stored stages of it hold about 140 GB).

### Releases and the source archive

A release enters the system through two jobs, which `ci-admin release` runs
for a rosdistro commit: a release check, which builds nothing, and one
source archive job for each release the archive does not hold yet.

```
ci-admin release --rosdistro-url https://raw.githubusercontent.com/example/rosdistro \
    --commit 5a071f7f --check-job release-check.json --archive-job source-archive.json
ci-admin archived
```

- **The archive.** The coordinator keeps each release's tarball under
  `archive` in its data directory, named by its SHA-256, with a record of
  the repository, tag, commit and packages. An entry is never replaced.
- **Reading it.** A job names a tarball as the input `archive:<sha256>`.
  The worker downloads it from the coordinator and checks the hash. A job
  that names a tarball the archive does not hold is refused when it is
  submitted.
- **Moved tags.** The check looks at the tag of every archived release
  again. A tag that names another commit than the archived one, or is
  gone, is reported, and builds go on reading the archive.
- **Where the logic is.** The check and the archive job are scripts in the
  configuration, and their job descriptions are the two files the command
  is given. The command adds their parameters and tells the coordinator
  to take each tarball in; the coordinator checks the job's own record
  against the release the command names.

### The reconciler

Given settings, the coordinator follows a rosdistro and keeps the
repositories in step with it, with nobody running a command:

```
ci-admin reconcile-config home-lab.json
ci-admin reconcile-status
ci-admin rebuild --package rcutils
```

- **Several distributions.** The settings are for one distribution,
  which they name; a second file with another name adds a distribution,
  and one with the same name replaces that distribution's settings.
  Each distribution has its own rosdistro, intakes and targets, and its
  own main. A target belongs to one distribution, and settings that
  name another's are refused. A repository is shared, as the
  repositories of the existing build farm are: it holds the packages of
  every distribution built for its platform, and the tools. It files
  each build under whose it is, as `rolling.rclcpp` or `tools.rosdep`,
  so two distributions may each have a package of one name, and a
  promotion of testing or of main lists, changes and takes away only
  the builds of the distribution it is for. A
  step takes each distribution in turn, and trouble in one does not
  keep the others from theirs. `reconcile-now`, `rebuild` and `promote`
  take `--rosdistro`; with more than one distribution `rebuild` and
  `promote` must be told which, and `reconcile-now` without it means
  every one. `reconcile-status` shows each, or the one named.
  `ci-admin remove-distribution <name>` removes a distribution's
  settings and leaves the repositories, its builds and its records.
- **Intake.** It asks the rosdistro's git server which commit the branch
  is at. For a new commit it runs the release check as a job, and then a
  source archive job for each new release. Builds go on from the last
  commit that was taken in whole; a commit whose check fails changes
  nothing and is shown with its problems.
- **Order and rebuilds come from one rule.** A package is up to date when
  what is published was built from the release's source against the
  builds of its dependencies that are published now. So a package waits
  for its dependencies, and when a dependency is published again its
  rebuild counter changes and the package is built again.
- **States.** Each package of each target is up to date, queued,
  building, blocked or failed. A failed build is tried again a set number
  of times, with a delay that doubles (`build_retries`,
  `retry_backoff_seconds`). After that it is tried once every
  `failed_retry_seconds`, a day unless set otherwise, since what broke
  it may have been mended outside its inputs; 0 turns that off. A change
  of its source or of a dependency, or a request for a rebuild, has it
  built at once.
- **A step publishes, then writes the indexes, then queues.** Every
  build that finished since the last step is published into the building
  stage, on every target; then the building index of each repository
  that changed is written, once; then builds are queued. So a build is
  queued only when the building index lists what it depends on, and
  `repository_url` in a target's settings names the building stage. A line in the log says what each step did and how long
  each part took, and `reconcile-status --json` has the time of the last
  step.
- **Nothing is kept in memory.** Every step reads where things stand from
  the database and writes down what it did. A restart, or a worker that
  dies with a job, delays builds and loses none.
- **Tests per target.** A target's settings say whether its builds run
  the packages' tests. Without tests, a package does not wait for what
  only its tests depend on.
- **Testing follows when a target comes to rest.** Last in a step, a
  target with no build queued or running has its testing stage brought
  up to date. A build waiting for its next retry does not hold this up.
- **Only a consistent set reaches testing:** the largest set of the
  target's builds in which every build was built against the builds of
  its dependencies that are in the set. A package that could not be
  built against a new build of something it depends on is not in the
  set, and neither is anything that depends on it; they leave testing
  until they build. A package whose own new release does not build
  stays, with the build it had.
- **The health gate.** A target's settings may give a `health_gate`:
  `packages` that the set must hold, a `package_count` it must reach,
  and a `package_percent` of the target's packages it must reach. These
  are the sync criteria of the existing build farm. A set that does not
  pass is not promoted, and testing stays as it is. A target without a `health_gate` has no gate.
- **Holding testing.** `ci-admin hold-testing <target>` stops promotion
  to a target's testing stage until `ci-admin release-testing <target>`.
  `reconcile-status` shows for each target why testing is as it is.
- **Targets move on their own.** Each target's testing stage is promoted
  when that target is ready, so one architecture can be ahead of another.
- **Keys that do not resolve.** A target's settings may say
  `"unresolved_keys": "unsupported"`. Without it, a rosdep key that has
  no rule for the target's platform fails the release check, and nothing
  of the commit is taken in. With it, the package that names the key is
  not built for this target, and neither is anything that depends on it;
  each is in the state `unsupported` and says which key, or which
  package it depends on. The release check then looks at every release
  each time, because the rules can change with no release changing. The
  health gate still counts every package of the distribution, so such a
  target needs a gate it can pass. A key in `skip_keys` counts as
  resolved.
- **Tool packages.** The builds, and some of the packages they make,
  need Python packages that are not ROS packages and belong to no ROS
  distribution, such as catkin_pkg and the parts of colcon. A rosdistro
  lists them in `tools.yaml`, each with its source repository, version
  and tag. The tools are no distribution's. They have settings of
  their own, given as a distribution's are but with `"kind": "tools"`
  in place of a name: the rosdistro to follow, `tools`, and targets of
  their own, each with the repository its tools are published into,
  which is the one the distributions of that platform use. Wherever a
  distribution is named, `tools` names them: `reconcile-now`,
  `reconcile-status` and `promote` take `--rosdistro tools`, and their
  testing and main are promoted by themselves, apart from any
  distribution's. A distribution's settings may not give `tools`.
  A commit's tools are taken in before any distribution's releases: a
  tools check looks at them, each new one is archived, and each is
  built and published for every target of the tools that holds
  packages of its format. Only when those builds have come to rest,
  each published or failed, does a distribution check the commit's
  releases; one that follows the same rosdistro waits for the tools of
  that very commit. That order is there because the release
  check, and every build, runs with tools that are tool packages: the
  job installs the ones its `tool_packages` parameter names from a
  repository when it starts, and no image holds them. The tools check
  needs none, so an empty system can start. `tools` gives a place and
  a job, as `check` and `archive` have, to `"check"` the tools, where
  they are archived too, and one for each format that is built:
  `"deb"`, `"rpm"` or both. The tools of a format without a place are
  left alone. `check` and `archive` may each give a `repository_url`,
  as a target does: where their jobs install their tools from. A tool's
  packages carry the versions the project itself gives them, with
  nothing of a target and no rebuild counter in them; the counter only
  tells one build of them from another. An entry may set what follows
  the dash, `debian_version`, or what follows the project's version
  before it, `upstream_version_suffix`, in place of what the project's
  `stdeb.cfg` says: a distribution may have a package of the same name
  and version of its own, and ours has to rank above it.
  A tool is a Debian package unless its entry names a spec file of the
  rosdistro under `rpm`; then it is built as an RPM from that spec, for
  the targets with RPM packages. The spec gives the package's name and
  the rest of its version; where its `Release` ends in `%{?dist}`, the
  package carries the version suffix of the target's repository, and
  the job is told it. A tool is built once: the
  targets share the job. It waits for the tools that make what its
  packages need. The status gives the tools apart from the
  distributions, and the site shows them on a page of their own, Tools:
  their targets, intake and main, and each tool's build on every
  target. A tool is rebuilt for all its targets together, by one new
  job: `ci-admin rebuild-tool <name>`, or the button on that page. The
  tools that are built against it are then built again too, each once
  for all targets. `ci-admin rebuild` refuses a tool.
  The same file may list binaries under `binaries`: packages that
  cannot be built because their source is not public, such as RTI's
  Connext. A binary is a set of Debian package files, each with the
  address it is fetched from and the SHA-256 it must have. The tools job
  fetches them once, checks each against its hash and against the name,
  version and architecture in its file name, and hands them over
  unchanged; they are published as a tool's packages are. A file is for
  every architecture or for the one the tools job runs on.
  A ROS package does not wait for a tool: a release that came in with
  an earlier commit goes on being built while a later commit's tools
  are. Without `tools` in the settings the file is not acted on. An architecture other than the one
  the tools are built on does not get them yet.
- **Build settings.** A release entry in the rosdistro may say, under
  `build` and by package name, how the build of a package differs from
  the build every package gets: `cmake_args`, arguments given to CMake
  after all others, and `compiler_flags`, flags given to the C and C++
  compilers after the platform's own. Either may stand under `deb` or
  `rpm`, for packages of that format only. Each is one word that starts
  with a dash. Under `rpm` there may also be `undefine_macros`, the
  names of RPM macros to undefine before the build, and
  `allow_absolute_rpath: true`, for a package whose programs or
  libraries are installed with an absolute run path, which the check of
  an RPM build otherwise refuses. The release check,
  the coordinator and the build job each refuse anything else, because
  the words are written into a makefile or a spec file. The release
  check also refuses settings for a package the release does not have,
  and arguments for CMake for a
  package that is not built with it. The settings are among a build's
  inputs, so changing them builds the package again, and what depends
  on it, for the targets of that format only. This is what stands in
  for the patches a bloom release repository carries on its packaging
  branches. There are no release repositories and a release cannot
  carry a patch: a change to the source goes upstream and gets a new
  version.
- **Packages a release leaves out.** `skip` in a release entry names
  packages in the source repository that are not released, which is
  what `<rosdistro>.ignored` in a release repository says.
- **Documentation.** One target's settings may say `"docs": true`. Its
  builds then run rosdoc2 on each package after it is built and leave
  the pages among the job's outputs. When the build is published the
  coordinator keeps the pages under `docs/<rosdistro>/<package>` in its
  data directory, in place of those of the build before. A package
  whose documentation cannot be built is published all the same, and
  the job's results say why there is none. `ci-admin docs` lists what
  is held.
- **Where the documentation is published.** With `--docs-publish-url`
  and `--docs-url`, the publisher stores the pages in a store of their
  own and the Distribution page links to them. They are never put where
  the site is, and the coordinator refuses a `--docs-url` at the site's
  address: the pages are HTML and scripts made from a package's source
  by a build job, and a page at the site's address could read the token
  a visitor gave the site.
- **Groups.** A package that depends on a group (`<group_depend>`) is
  built and run with the members of the group that are built for the
  target, and waits for them. A member that is not built for a target
  does not take the package with it. Each target's jobs are told which
  packages are built for that target, so the packaging finds the same
  members: bloom's macros for RPM, dyndeb for Debian. Conditions in a
  manifest are decided with `DISABLE_GROUPS_WORKAROUND` set, so the
  dependencies a manifest lists for tools that cannot resolve a group
  do not count. Where it runs, a package requires every member, unless
  its release says under `build` that one is enough: `run_with_one_of`
  names such groups, each with the member that is preferred. The
  package then requires any one member, the preferred one first for
  Debian and suggested for RPM, and is still built with all of them.
  `rmw_implementation` needs this, so that installing it does not
  bring in every RMW. The release check refuses a group the package
  does not depend on and a preferred member that is not in the group.
- **Not done:** build settings other
  than those above, such as a dependency a package does not declare
  or a path for the scan of a package's libraries; reporting a failed
  build anywhere but on the site and through alerts; cross-references
  between the documentation of packages; removing from the building
  stage a package that is no
  longer released (it leaves testing at the next promotion, and main at
  the next promotion after that), and removing its documentation;
  building documentation again when rosdoc2 changes and the package
  does not; rebuilding when the job image or the
  job script changes.

### The site

People watch the system on a site that the coordinator does not serve. The
coordinator writes what a visitor may see to object storage, and the pages
in `site/` read it from there, so no visitor's request, and no scraper's,
reaches the coordinator.

```
CI_PUBLISH_ACCESS_KEY=... CI_PUBLISH_SECRET_KEY=... \
ci-coordinator ... --publish-url https://store.example/bucket/folder \
    --publish-region auto --site-dir site
```

- **The store** is anything that speaks the S3 API: the coordinator only
  puts objects, with the bucket named in the path. The bucket, the key that
  may write to it, and serving it to the public are set up in the store.
  Nothing is published unless `--publish-url` is given.
- **What is written,** below the bucket or folder:

  | Object | What it holds | Written |
  |---|---|---|
  | `data/heartbeat.json` | The time, and how many jobs wait to be published | Every step |
  | `data/overview.json` | Queue, workers, and each distribution's targets | When it changes |
  | `data/distributions/<name>.json` | Every package on every target: state, versions in building, testing and main, why | When it changes |
  | `data/jobs.json` | Every running job, the next 100 queued and the last 200 finished | When it changes |
  | `data/workers.json` | Workers that called in the last hour, with what each says of its machine and what is wrong with it | When it changes |
  | `repos/<name>/<stage>/...` | The stages of the package repositories named by `--publish-stages`, each a whole apt or RPM repository | When a stage changes |
  | `data/site.json` | The address the site's controls send their calls to (`--api-url`) | When it changes |
  | `data/calls.json` | The last 100 things done with a token: when, which token, its class, and what, in words | When it changes |
  | `data/docs.json` | Which packages have documentation, of which version, and the address it is read at (`--docs-url`) | When it changes |
  | `data/health.json` | What is wrong, the newest sample of the coordinator and PostgreSQL, and a day of samples | When it changes |
  | `data/health-month.json` | 30 days of the same numbers: the lowest, mean and highest of each hour | When it changes, which is each hour |
  | `data/machines/<name>/day.json` | A day of samples of one worker's machine | Every `--machine-history-seconds` (default 300) |
  | `data/machines/<name>/month.json` | 30 days of that machine: the lowest, mean and highest of each hour | Each hour |
  | `data/jobs/<id>.json` | One job: state, times, worker, parameters, artifacts, how much log | When the job changes, once it has started |
  | `logs/<id>/<attempt>/<n>.txt` | The log in pieces of 128 KiB | As the log grows; a full piece once |

- **A step** is taken every `--publish-interval-seconds` (default 10).
  Every document says when it was written. The heartbeat is written at the
  end of every step, so a reader can tell a quiet system from a stopped
  one; the site warns when the heartbeat is more than two minutes old.
- **Nothing is missed.** The database counts every change to a job, and a
  job stays unpublished until the change it was read at is stored. A
  store that fails, or a coordinator that stops, delays publishing and
  loses none of it. Given a `--publish-url` it has not published to
  before, the coordinator publishes every job again.
- **The pages** are `index.html`, `ci.html`, `run.html?id=<id>` and
  `change.html?id=<id>` for CI, `tools.html`, which lists the build
  system's tools and rebuilds one, `distributions.html`, which lists
  each distribution with its targets, `distribution.html?name=<name>`,
  `jobs.html`, `job.html?id=<id>`, `workers.html`, `worker.html?machine=<name>`,
  `system.html` and `submit.html`. They are plain files
  with relative addresses, so they work from any folder of any static
  host. `--site-dir` stores them beside the data each time the coordinator
  starts. A page fetches what it shows again every 15 seconds; the page
  of a running job, the Workers page and the System page every 5, which is
  how console output follows the job. What is read is shown as text, never
  as markup.
- **What is public.** Everything above, to anyone who can read the store:
  job parameters that are single short values, the start of each command,
  worker token names, the paths of the disks a worker watches, and logs.
  A job's whole description is not
  published. The log of a job that reads a private stored file is not
  published either; the job's page says so.
- **Not done:** artifacts and test results (the page lists artifact
  names and sizes only); removing what was published for jobs that no
  longer exist. If the database is replaced and the store is not, pages
  of jobs from before stay until a job of the same number is published.

For development, a store in a container is enough. With Garage:

```
podman run -d --name garage -p 127.0.0.1:3900:3900 -p 127.0.0.1:3902:3902 \
    -v ./garage.toml:/etc/garage.toml docker.io/dxflrs/garage:v2.1.0 /garage server
garage layout assign -z dc1 -c 1G <node id> && garage layout apply --version 1
garage bucket create site && garage key create site-key
garage bucket allow --read --write site --key site-key
garage bucket website --allow site
```

Each `garage` command there is run as `podman exec garage /garage ...`, and
`garage.toml` is the single-node configuration from Garage's quick start with
`s3_region = "garage"` and a `[s3_web]` section. With
`--publish-url http://127.0.0.1:3900/site --publish-region garage`, the site
is at `http://site.web.garage.localhost:3902/`.

### Health

The Workers and System pages show how the machines, the coordinator and
PostgreSQL are doing, and what is wrong.

- **Workers** sample their machine every 10 seconds and send the newest
  sample with the calls they already make: the load average, the memory
  available, and how full the disk of the work directory is. Give
  `--watch-disk <dir>` for each further disk to watch, such as the one the
  container runtime keeps its images on. On Linux the numbers come from
  `/proc` and from `df`; where there is no `df`, as on Windows, from one
  PowerShell command, every 30 seconds. What cannot be had is left out.
- **The coordinator** samples itself, its machine and PostgreSQL every
  `--health-interval-seconds` (default 60): the memory it holds, the disk
  of the data directory, the size of the database, its connections and
  how long it takes to answer, the queue and the workers. A day of samples
  is kept in the database, so the history outlives a restart.
- **Problems** are worked out each time the state is published, in plain
  words:

  | Problem | When |
  |---|---|
  | A disk is nearly full | 95% or more of it is used, on a worker or on the coordinator |
  | Memory is short | Less than 5% of it is available |
  | A worker is silent | It has not called for three of the calls it should have made: 30 seconds with the default intervals |
  | Jobs wait and no worker can take them | They have waited a minute for a pool and platform with no worker online |
  | PostgreSQL is short of connections | 90% or more are in use |

- **A worker that starts again** says who it is, from the `worker-id` file
  in its work directory. Its earlier registration is dropped from the
  list at once, and the job that registration was running goes back to the
  queue at once. A worker that was drained and has stopped is not listed
  as silent.
- **A worker that stays silent** stays in the list, as a problem with a
  reminder each day, until it calls again. To take a machine out of
  service for good, drain it (`ci-admin drain-worker`) or revoke its
  token: it then leaves the list and its problem is cleared.
- **Private certificate authorities.** `--ca-file <file>` names more
  certificate authorities for the coordinator to trust, beside the public
  ones, when it calls an `https://` address: the store, a metrics backend
  or a webhook.
- **Export.** With `--otlp-url http://collector:4318` the coordinator also
  posts every sample, and what each worker last said, to
  `<url>/v1/metrics` as OTLP over HTTP in JSON. This is for a metrics
  backend, which is a separate service such as Prometheus with Grafana
  that the system neither includes nor needs: it is of use for free-form
  queries and for history beyond 30 days. The metrics are
  gauges named `ros2ci.*`; a worker's carry its number, pool and token
  name. `CI_OTLP_AUTHORIZATION`, if set, is sent as the `Authorization`
  header. A backend that fails is reported once in the coordinator's log
  and delays nothing else.
- **Not done:** processor use on Linux beyond the load average; memory
  and load on macOS.

Health was tested on 2026-12-08 on one machine, with a real worker, the
site read in Firefox from the local store, and an OpenTelemetry Collector
as the metrics backend:

| What happened | In the store | On the open System page |
|---|---|---|
| The disk a worker watches was filled, three times | After 12 to 16 s | After 15 to 20 s |
| The disk was cleared, three times | After 16 s | After 19 to 20 s |
| The worker was killed | After 29 s | After 33 s |

The collector took every export, and served the same numbers on as
Prometheus metrics. A worker that was killed while it ran a job and
started again took the place of its entry, and the job went back to the
queue. A job submitted for a pool with no worker was listed as a problem
after a minute.

### Alerts and history

The coordinator tells a webhook when something is wrong, and keeps a
history of each worker's machine and 30 days of history of everything.

- **Alerts.** Give `--alert-url <url>`, once for each receiver. When a
  problem of the list above has stood for `--alert-after-seconds`
  (default 60) the coordinator posts one JSON document to each address;
  when it has been gone for `--alert-clear-after-seconds` (default 60) it
  posts another. A problem that comes and goes within the delay sends
  nothing. A problem that still stands is announced again every
  `--alert-remind-seconds` (default 86400; 0 for never). Nothing about
  the receiver is assumed but that it takes an HTTP `POST` and answers
  with a status from 200 to 299; a chat service that wants its own
  message format needs a small adapter in front of it.
- **The document:**

  ```
  {"version": 1, "id": 41, "event": "appeared", "at": "2026-12-09T01:09:00Z",
   "site": "https://builds.example/",
   "problem": {"id": "worker/52b7c4cee24fcbef/disk:/work", "about": "worker",
               "worker_id": 7, "since": "2026-12-09T01:08:00Z",
               "text": "Worker 7 (builder, pool release): the disk that holds /work is 98% full, with 2.0 GB left"},
   "open": [ ...every problem that has been announced and not cleared, in the same form... ]}
  ```

  `event` is `appeared`, `cleared`, `reminder`, `alive` or `test`; the
  last two have no `problem`. A problem's `id` stays the same for as long
  as it stands, while the numbers in its text change, and a worker's
  stays the same when the worker starts again. `open` lets a receiver
  that missed a message put itself right from the next one. `site` is
  what `--site-url` gives. The `X-Ros2ci-Event` header repeats the event.
- **Proof of origin.** If `CI_ALERT_AUTHORIZATION` is set, it is sent as
  the `Authorization` header. If `CI_ALERT_SECRET` is set, the
  `X-Ros2ci-Signature` header holds `sha256=` and the HMAC-SHA256 of the
  body under that secret, in hexadecimal.
- **Delivery.** The problems that stand and the messages not yet
  delivered are kept in the database, and a change is written together
  with its messages. A restart of the coordinator neither loses a message
  nor sends one again. A message that fails is tried again after 10
  seconds, then 20, 40 and so on up to an hour, for a day; a webhook's
  messages are delivered in order. A receiver can still see a message
  twice if its answer is lost on the way: the `id` tells. A webhook that
  has failed three times in a row is itself a problem, shown on the System
  page and sent to the other webhooks. Only the host of a webhook is ever
  shown or logged, because its address may hold a secret.
- **A stopped coordinator** cannot say so. With `--alert-alive-seconds <n>`
  it posts an `alive` event that often, so that the receiver can raise the
  alarm when they stop. These are not kept or sent again.
- **One more problem:** the site has not been published for five minutes.
  The site cannot show this one, so it is only ever an alert.
- **`ci-admin alerts`** lists the problems and what waits for each
  webhook. **`ci-admin test-alert`** sends a `test` event to every webhook
  now and says how each answered.
- **History of each worker.** The coordinator keeps a sample of each
  worker's machine with each of its own, for a day: load, processors in
  use, memory available, and the space left on each watched disk. The
  name of a worker on the Workers page leads to a page with these as
  charts. The history is kept by machine, so it goes on when a worker
  starts again. It is published every `--machine-history-seconds`
  (default 300), each machine at its own moment in that time, so the
  page of a worker is up to five minutes behind.
- **30 days.** When an hour is over, the lowest, the mean and the highest
  of each number in it are kept, for the system and for each machine, for
  30 days. The System page and the worker pages have a choice between the
  last day and the last 30 days.
- **Not done:** mail, chat or pager messages sent directly; alerts about
  single jobs or packages; the histories of machines that are gone are
  never removed from the store.

Tested on 2026-12-08 on one machine with default settings, a real worker
and a receiver that checked the signature of every message:

| What happened | What the webhook got |
|---|---|
| The disk a worker watches was filled | `appeared` after 70 s |
| The disk was cleared | `cleared` after 61 to 71 s |
| The worker was killed | `appeared` after 90 s: 30 s of silence and the delay |
| The worker was started again | `cleared` after 58 s |
| The webhook answered 503 while the disk filled | Tries at 0, 10, 30 and 70 s; listed as a problem on the System page after the third |
| The coordinator was restarted while the message waited, then the webhook came back | The message once, 30 s after the webhook was back |
| The store could not be reached from the start | `appeared` after 360 s: five minutes without a step published, and the delay |

Tested again on 2026-12-09 with a receiver that spoke HTTPS under a
certificate authority made for the test, given with `--ca-file`:

| What happened | What the webhook got |
|---|---|
| The receiver was stopped for 11.5 minutes; in that time a worker was killed and started again, and the coordinator was restarted | Tries at 0, 10, 30, 70, 150 and 310 s that failed; `appeared` and then `cleared`, each once, 26 s after the receiver was back |
| A killed worker's last call was set three hours back | Nothing: the worker stayed listed as silent and its problem stayed open |
| That worker was drained | `cleared` after 58 s, and the worker left the list |
| The coordinator was started without `--ca-file` | Nothing; `ci-admin test-alert` says the certificate's issuer is not known |

The scale test's full build of 10,000 jobs was run twice with 200
stand-in workers and the publisher on. In one run the workers said
nothing of their machines; in the other each said how its machine was
doing every 10 seconds, as a real worker does, which also turns on the
history of each machine:

| | Workers say nothing | Workers report health |
|---|---|---|
| Full build | 650 s | 473 s |
| Coordinator | 147 s of processor time, 210 MB at its largest | 133 s, 216 MB |
| Samples of the system | One every 60 s, none late | One every 60 s, none late |
| Samples of machines kept | None | 2,626 of 202 machines in 13 minutes |
| Histories written to the store | | 202 every five minutes, 12 to 30 in any 30 s |

The run with health was the faster one, so the difference between the
two is the machine's, which was short of memory, and not a cost of
health: none could be measured. At 200 workers the histories are 58,000
writes to the store a day, each of about 70 kB once a day of samples is
kept. What that costs at a hosted store has not been checked.

### Control

The admin API is made to face the internet: the site's forms and `ci-admin`
call the same API, and a call without a valid token is answered 401 before
anything else is looked at.

- **Three classes of token.** The first token is an admin's.

  | Class | May |
  |---|---|
  | Submitter | Start jobs from the templates and in the pools its token names; see, cancel and run again the jobs it started; ask which token it is |
  | Operator | Also read everything but the tokens; cancel and run again any job; rebuild a package; drain, disconnect and reconnect workers; pause and resume pools; hold and release testing; take the rosdistro in again; send a test alert |
  | Admin | Everything: also issue and revoke tokens, store templates and files, submit a job description as it stands, set up the reconciler and the repositories, promote main |

  A call that is not in a class's list is answered 403 and changes
  nothing. A call that is new to the code needs an admin until it is
  listed for another class.
- **Templates.** A template is a job description with a name, the platform
  it runs on, the pools it may run in, and a list of parameters, each
  text, true or false, a whole number, or one of a list of choices, with
  an optional default. `ci-admin store-template <name> <file>` stores one
  and `ci-admin start <template> --param name=value` starts a job from
  it. What is given for the parameters is put in the job's `parameters`,
  which the job reads as `params.json`. Nothing else of the job can be
  changed by whoever starts it: not the image, the command, the inputs
  or the platform. A parameter the template does not list is refused. A
  template whose job could not be queued is refused when it is stored.

  ```json
  {
    "description": "CI on Linux",
    "os": "linux", "arch": "amd64",
    "pools": ["ci"],
    "parameters": [
      {"name": "branch", "description": "The branch to test"},
      {"name": "build_type", "type": "choice",
       "choices": ["Debug", "Release"], "default": "Release"},
      {"name": "coverage", "type": "bool", "default": false}
    ],
    "job": {"image": "...", "command": ["..."]}
  }
  ```
- **Who asked.** A job records the token that started it, the template it
  came from and the job it runs again. That is what makes a job a
  submitter's own.
- **Run again.** `ci-admin rerun <job-id>` queues a new job that is the
  same as an earlier one. A job of the reconciler is not run again this
  way, because nothing would take what the copy built: rebuild the
  package. A submitter can run its job again only while its token still
  names the template and the pool, and the template still exists.
- **Disconnect.** `ci-admin disconnect-worker <worker-id>` cuts one worker
  off without touching the others under its token. Its next call is
  refused, it cannot register again under its name, and the job it was
  running goes back to the queue at once, as an infrastructure failure
  with the usual delay before the retry. A worker program that is still
  alive stops the job's container at its next report and exits; the same
  now happens when its token is revoked. Nothing else is done to the
  machine: if the worker program itself hangs, the build keeps running
  until someone deals with it. The worker stays in the list as
  disconnected, which is not a problem and raises no alert, until
  `ci-admin reconnect-worker` lets it register again.
- **Pause.** `ci-admin pause-pool <pool>` gives the workers of a pool no
  more jobs. Jobs that are running go on to their end and new jobs wait
  in the queue. `ci-admin resume-pool` lets it go on. A pause outlives a
  restart. A paused pool is not listed as a problem.
- **Who did what.** Every call that is not a plain read is recorded with
  the token, its class, the call and the status it was answered with,
  refused calls among them. `ci-admin calls` lists them.
- **TLS.** `--admin-tls-cert` and `--admin-tls-key` put the admin API on
  TLS. `ci-admin` takes an `https://` address and trusts the public
  certificate authorities, and those in `--ca-file` beside them. Without
  a certificate the coordinator warns when the admin API listens on an
  address other machines can reach.
- **Limits on each address.** An address is an IPv4 address or the first
  64 bits of an IPv6 address.
  - After 10 calls from one address were answered 401
    (`--admin-refused-per-minute`), its connections are closed unanswered,
    before any handshake, until a minute after the first of them. This
    holds for every caller at that address, the right token or not.
  - One address may have 8 connections open at once
    (`--admin-connections-per-source`).
  - A client has 10 seconds in all for the handshake and the head of its
    request, so a client that sends nothing cannot hold a thread.
  - A token that is not 64 hexadecimal digits is refused without asking
    the database.
  - Each minute in which connections were closed this way, the
    coordinator's log says how many.
- **Not done:**
  - Behind a proxy every call comes from the proxy's address, so the
    limits would treat all callers as one. The coordinator does not read
    a forwarded address.
  - The limits answer a flood from few addresses. A flood from very many
    is for a firewall or a CDN in front.
  - The worker API has none of these limits.
  - The record of calls is never trimmed.
  - A token does not expire.

#### Control from the site

With `--api-url <address>` and `--site-url <address>` the site has
controls. The first is the admin API as visitors reach it, which the
coordinator publishes in `data/site.json`; the second is where the site
is, and pages from there, and from nowhere else, may call the admin API
from a browser.

- **Where the controls are.**

  | Page | Controls | Token |
  |---|---|---|
  | Submit | Start a job from a template | Submitter |
  | Job | Cancel; run again | Submitter, for its own jobs |
  | Workers | Drain, disconnect and reconnect a worker; pause and resume a pool | Operator |
  | Distribution | Hold and release testing on a target; take the rosdistro in again; rebuild a package and what depends on it | Operator |
  | Distribution | Promote testing to main; set main back to an earlier record. The difference is shown first | Admin |
  | System | None. It lists who did what | |

- **Asking.** The buttons are there for everyone. A button opens a panel
  that says what will happen and asks for a token; nothing is sent until
  it is confirmed. A token of too low a class is told so without a call.
- **The token** is kept in the browser tab, in its session storage, until
  the tab is closed or "Forget token" is pressed, and the top bar says
  which token the tab holds. It is sent in the `Authorization` header to
  the address in `data/site.json` and nowhere else. Reading the site
  sends no token and makes no call to the coordinator.
- **Other origins.** The coordinator names the site's origin, and only
  that, in its answers, so a browser lets no page from elsewhere read an
  answer or send a token. What a browser asks before a call (`OPTIONS`)
  is answered for the site's origin and is otherwise one more call
  without a token.
- **Who did what** is published in words, with the token's name and
  class, for the last 100 things done; the System page lists them, from
  the site or from a terminal. Refused calls are not published;
  `ci-admin calls` lists those too. The Job page says which token asked
  for a job, from which template, and which job it runs again.
- **Not done:**
  - Storing templates and issuing tokens from the site; both are for
    `ci-admin`.
  - The Submit page lists templates only after a token is given.
  - The pages of a job that is queued and not started show only a Cancel
    button, because nothing is published about such a job.
  - Automatic triggers from git refs.

Tested on 2026-12-09 with Firefox 161.0, driven by a script, against the
scale test's distribution of 200 packages with 32 stand-in workers. The
site was read through a server that wrote down every request it was
sent. 34 checks, all passed:

| What was done in the browser | Result |
|---|---|
| A control confirmed with no token, and with a token the coordinator does not know | Nothing sent; refused with 401; nothing changed |
| An operator's control with a submitter's token, and the promotion of main with an operator's | Refused in the page, without a call |
| Start a job from a template; cancel it while queued; run a finished one again | Each done, and recorded against the submitter's token |
| A submitter cancelling a job that is not its own | Refused by the coordinator |
| Pause and resume a pool; drain, disconnect and reconnect a worker | Each done |
| Hold and release testing; take the rosdistro in again; rebuild a package | Each done |
| Promote main; promote again after the rebuild; set main back to the first record | The difference was shown first each time; each done |
| Who did what on the System page | Listed with the three tokens' names |
| The 219 requests the site's host was sent | All `GET`; none carried an `Authorization` header or a token |

Not tested: any browser but Firefox; the controls with the admin API on
TLS (the lab used plain HTTP on this machine); a phone-sized window; the
dark colours of the new parts.

Tested on 2026-12-09. The scale test's full build of 10,000 jobs was run
with 200 stand-in workers that report health, the publisher on and the
admin API on TLS, while a program on the same machine called the admin
API as fast as it could with tokens of the right shape that the
coordinator does not know:

| | Full build | Coordinator's processor time | The flood |
|---|---|---|---|
| Left alone | 468 s | 110 s | None |
| Flooded from one address | 537 s | 149 s | 3.7 million calls, 6,900 a second: 97 answered 401, the rest closed unanswered |
| Flooded from 2,000 addresses | 542 s | 184 s | 3.0 million calls, 5,600 a second: 180,000 answered 401 (333 a second, each a handshake and a question to the database), the rest closed unanswered |
| The same flood aimed at a stand-in that only closes connections | 564 s | 124 s | 3.5 million calls |

The build was slower with the flood aimed elsewhere than with it aimed at
the coordinator, so the 15% is what the flooding program cost this
machine of 4 cores, not what the calls cost the coordinator. The
coordinator itself spent 39 s and 74 s more processor time over nine
minutes: at most 14% of one core. `ci-admin` from another address worked
throughout. The flood came from this machine only, over the loopback
interface.

With a real worker running a job in a container, `disconnect-worker`
put the job back in the queue, the worker stopped the container and
exited, and no problem was raised.

The coordinator was 314 to 342 MB at its largest in these runs, against
216 MB before. The admin API now has 16 threads where it had 4, and the
allocator keeps memory for each thread: the test asks for the state of
all 10,000 builds every five seconds, a reply of 2.5 MB, and each thread
that has answered it keeps about 9 MB. Measured apart: 155 MB after 64
such calls, 42 MB with the allocator held to one pool
(`MALLOC_ARENA_MAX=1`).

### CI for pull requests

A **change** is one pull request, or a branch or a commit that a person
names. A **run** tests a set of changes together, each at an exact
commit: a job for each platform of a **CI definition**, which builds and
tests a workspace with each change's commit in the place of its
repository's branch. Nothing here knows a forge: a pull request is found
by the git ref its forge serves its head under.

```
ci-admin ci-config settings.json
ci-admin ci-run core https://github.com/ros2/rcutils#512 https://github.com/ros2/rcpputils@some-branch
ci-admin ci-status 1          # exits with 1 if the run failed
ci-admin ci-rerun 1
ci-admin ci-cancel 2
```

- **Settings.** `definitions` lists the definitions. Each has a `name`,
  the `repos_file` of its workspace, the `repositories` whose changes it
  tests, and `platforms`: for each a `name`, the `pool`, `os` and `arch`
  its job runs on, and the `job`, a job description. `pull_ref` says
  where a forge serves a pull request's head; it is
  `refs/pull/{number}/head` unless given, which is right for GitHub,
  Gitea and Forgejo. `settle_seconds`, 120 unless given, is how long
  after its last event a change is tested once runs start by
  themselves; a run a person starts does not wait.
- **A run started by hand** names one change or several, of different
  repositories of the definition, ten at most. The coordinator asks each
  repository's git server which commit the pull request or branch is at,
  and the run tests exactly those commits. Each platform's job is the
  definition's, with the repos file as its input and three parameters
  more: `changes`, each with `url`, `ref` and `commit`; `ci_run`; and
  `ci_platform`.
- **A run has passed** when the job of every platform has succeeded, and
  has failed when all are over and one has not. Cancelling a run cancels
  its jobs. Running it again starts a new run of the same changes, each
  at the commit it is at then.
- **Who may.** A submitter starts runs of the definitions its token names
  as templates, in the pools it names, and sees, cancels and runs again
  its own. An operator acts on any run. The settings are an admin's.
- **The workspace job** fetches the repos file, then puts each change's
  repository at its commit: it asks for the commit itself, and for the
  ref it was read from if the server does not give out commits. A
  repository the repos file does not have is added. `results.json` lists
  the changes with where each was put.
- **The site** has a CI page, with the runs that are going, the latest
  ones and what each definition tests; a page for each run; and a page
  for each change, with every run it was part of. The data is
  `data/ci.json`, `data/ci/runs/<id>.json` and
  `data/ci/changes/<id>.json`, for the latest hundred runs.
- **A forge adapter** makes runs start by themselves. `forges` lists the
  forges: for each its `kind`, which is `github`, where its
  repositories' addresses begin (`web`), where its API is (`api`), the
  `token_file` its credential is in, and `poll_seconds`, 60 unless
  given. A definition with `"automatic": true` has its repositories
  watched through their forge: the coordinator lists their open pull
  requests on that timer, and runs one a while after it is opened,
  pushed to or marked ready. `settle_seconds` is that while: several
  events close together make one run. `base_branches` names the
  branches a pull request must be for; a draft is not run.
- **The credential** is never a setting: the settings name its file. The
  file is read each time it is used, and one that anyone but its owner
  can read is refused. For GitHub it is a token that may set commit
  statuses.
- **Linked pull requests.** A line `Depends-On:` in a description names
  another pull request, by its address, as `owner/repository#number`,
  or as `#number` in the same repository. The link is two-way when both
  have one author: the two are then one group, whichever names the
  other, groups are whole chains, and a group has one run, reported on
  every member. A link to another author's pull request is one-way: it
  and its group are tested with the one that names it, and the result
  is said on that one alone. Nothing starts when an edit leaves the
  group and its commits as they were.
- **What stops a run** is said on the pull request and on its page here:
  a `Depends-On:` line that cannot be read, one that names a pull
  request that was closed without being merged, is a draft, or is not
  watched, two linked changes of one repository, or more than ten. One
  that names a merged pull request is run without it.
- **On the forge** each pull request a run reports on carries the run's
  state under the name `ci`, with a link to the run's page when
  `site_url` is set: pending when it is queued, then success, failure,
  or error for a run that was cancelled. A run that another takes the
  place of says no more.
- **Not done yet:** approval before a first-time author's pull request is
  run, commands in comments, webhooks, accepting another author's link,
  and a credential that is the build system's own and not a person's.

## Testing

The tests are defined by `ci/Dockerfile.test` and run the same way anywhere
there is a container runtime:

```
docker build -f ci/Dockerfile.test -t buildsystem-test .
docker run --rm buildsystem-test
```

Some tests need a service, and are skipped unless an environment variable says
where it is:

| Variable | Service | Tests |
|---|---|---|
| `CI_CONTAINER_RUNTIME` | A container runtime's socket | The worker running real jobs |
| `CI_POSTGRES_URL` | A PostgreSQL server whose user may create databases | The database client and the coordinator |
| Both | | The end-to-end tests |

The comment at the top of `ci/Dockerfile.test` shows how to supply both.

Without a container, the same checks are:

```
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo build --workspace
cargo test --workspace
```

The build comes first because the end-to-end tests run the built programs.

### The scale test

`ci-scale` makes up a ROS distribution and stands in for everything
outside the coordinator: the rosdistro's git server, and workers that
answer each job at once with what it would have left behind. What is left
to measure is the coordinator, the reconciler and the database.

```
ci-scale generate --packages 2000 --output distribution.json
ci-scale run --distribution distribution.json --coordinator http://127.0.0.1:8443 \
    --git-listen 127.0.0.1:8446 \
    --workers linux:amd64:2:pull-request-token --workers linux:amd64:60:release-token \
    --workers linux:arm64:40:release-token
ci-admin reconcile-config settings.json        # the full build starts
ci-scale bump distribution.json --package pkg_00000 --rebuilt expected.txt
                                               # a release of the lowest package
```

The generated distribution has the shape of Rolling as its rosdistro
cache had it on 2026-11-26 (1,600 packages, 642 repositories, 6.5
dependencies a package, a longest dependency chain of 42, 91% of the
packages standing on the lowest one), scaled to the number of packages
asked for. The reconciler's settings name the git server as the
rosdistro's repository, and each target's job carries a `scale`
parameter that says what to pretend to build;
`crates/scale/example-settings.json` is the settings the measurements
below were made with, for repositories named `scale-resolute`,
`scale-trixie` and `scale-el10`.

Measured on 2026-11-28 with 2,000 packages in 690 repositories on 5
targets (three apt, two RPM, in three repositories), 100 stand-in
workers, and the coordinator and PostgreSQL 17 together on one machine
with 4 cores and 8 GB of memory:

| | Full build from nothing | New version of the lowest package |
|---|---|---|
| Builds | 10,000 | 9,605, which is every build that depends on it and no other |
| Time | 7 min | 7 min |
| Coordinator | 99 s of processor time, 193 MB at its largest | 101 s, 204 MB |
| PostgreSQL | 106 s of processor time, 388,000 transactions | 107 s, 361,000 transactions |
| Database size | 9 MB to 246 MB | 246 MB to 449 MB |
| Longest step of the reconciler | 16 s, to queue 960 builds | 16 s |

In both, every build was queued only after the builds it depends on
were published and listed in the index. The time is the reconciler's:
the dependency chain is 42 packages long and each link needs a step.
With nothing to do, a step takes 0.2 s.

How many connections the coordinator may open to the database
(`--database-connections`) decides how long a step that queues hundreds
of builds waits behind the stand-in workers, which all answer at once as
real ones do not. The same test with 1, 4 and 8 connections:

| Connections | 1 | 4 | 8 |
|---|---|---|---|
| Full build | 9 min 45 s | 7 min 30 s | 7 min |
| Mass rebuild | 9 min 30 s | 7 min 45 s | 7 min |
| Longest step | 33 s | 20 s | 16 s |
| Queueing a build | 32.9 ms | 15.7 ms | 12.5 ms |
| of which waiting for a connection | 24.2 ms | 5.1 ms | 1.7 ms |
| Worker calls that were dropped and made again | 3,288 | 3,164 | 1,699 |

The reconciler logs, with each step that did something, how long it
waited for a connection and how long it used one, beside the same for
all callers together. With 8 connections the machine's four processors
are the limit, not the connections.

What the database grows by is the jobs: each build job carries the list
of the distribution's 690 releases, about 110 kB, which the database
stores in about 16 kB. Nothing removes old jobs yet.

The dropped calls are those that found the coordinator's connection
queue full; they were closed and made again, and none was lost.

The stages were tested with the same distribution on 2026-12-02, while a
client read the testing and main stages of every target without pause
(86,100 reads of the top of an index) and checked each new list against
what every build in it was built against. `ci-scale run --fail-file`
names packages whose builds are to fail.

| Step | What testing did | What main did |
|---|---|---|
| Full build of 10,000 | Empty until each target had nothing left to build, then all 2,000 packages in one step | Empty |
| `ci-admin promote` | | Took the 10,000 builds; first record |
| New version of the lowest package, 9,605 rebuilds | Unchanged throughout the rebuild, then 1,921 packages a target in one step | Unchanged; its 9,605 older builds stayed stored |
| New version of a package 874 others depend on, one of which cannot be built against it | The package that failed and the 72 that depend on it left testing; 802 moved to their new builds. On the target with a health gate that names the failed package, nothing changed | Unchanged |
| The failed package builds | All 2,000 again, on every target | Unchanged |
| `ci-admin promote` | | 9,605 builds updated; second record |
| New version of a package, which does not build | Unchanged: the build before it stays | Unchanged |
| It builds | It and the 39 that depend on it move | Unchanged |
| `ci-admin promote --to` the first record | Unchanged | Lists exactly what it listed after the first promotion |

The client never saw a package beside a build of a dependency it was
not built against, and never found a file missing that a current list
named. At each quiet moment every file each stage listed was there, and
the files on disk were exactly those the database knew: 34,000 for the
10,000 builds at first, 66,657 while main kept the older builds. The
machine was short of memory that day, so no times are given.

A repository from the commit before stages, with 1,000 builds, was
upgraded in place: the same 3,400 files, the same package lists in the
building stage, testing filled by the reconciler's first step, and the
old files removed once nothing listed them.

Several distributions were tested on 2026-12-11 with the 2,000 packages
split across two, 1,000 each from different seeds, on the same five
targets each (ten targets, six repositories) and 100 stand-in workers
that both distributions share. `ci-scale run` takes each as
`--distribution <name>=<file>` and serves its rosdistro at
`/<name>/rosdistro.git`.

| Step | Result |
|---|---|
| Full build of both from nothing | 10,000 builds, 5,000 for each, in 7 min; both were built at the same time |
| What each repository holds | 1,000 packages for each architecture in building and in testing, and no file of the other distribution among 34,000 |
| New version of the lowest package of one | 4,800 rebuilds in 5 min 40 s, all of that distribution: the 960 packages `ci-scale bump` named, on its five targets. No job was queued for the other, and none of its package rows changed |
| `ci-admin promote` without `--rosdistro` | Refused: it must say which distribution |
| `ci-admin promote --rosdistro rolling` | 5,000 builds into main on that distribution's five targets; the other's main stayed empty |
| Coordinator | 82 s of processor time and 232 MB for the full build; the longest step queued 480 builds in 5.7 s |

The machine was swapping throughout, so the times say only that two
distributions cost no more than one of the same total size.

The same was tested on 2026-12-11 with the repositories shared and
served as the existing build farm's are: the two distributions, 1,000
packages each, on the same five targets each, into three repositories
that both use, served under two names: `ubuntu`, with the suites
`resolute` (two architectures) and `noble`, and `rhel`, with the
release `10` (two architectures). Every package name is in both
distributions.

| Step | Result |
|---|---|
| Full build of both from nothing | 10,000 builds in 5 min 45 s, none failed |
| What each suite and release lists | 1,000 packages of each distribution for each architecture, in building and in testing; `rhel/testing/10/<arch>` is served, and nothing under a repository's own name |
| The pool the two suites share | 2,000 package directories for an architecture, each with a build for `resolute` and one for `noble` side by side |
| New version of the lowest package of one | 4,800 rebuilds in 4 min: the 960 packages `ci-scale bump` named, on its five targets. No job was queued for the other, and none of its records changed |
| `ci-admin promote` without `--rosdistro` | Refused |
| `ci-admin promote --rosdistro rolling` | 5,000 builds into main, all of that distribution; main listed none of the other's until it was promoted too, which then added its 5,000 and changed none of the first's |
| Coordinator | 3 min 31 s of processor time and 167 MB for all of it; the longest step queued 480 builds in 6.4 s |

No tools were built in it: the stand-in workers do not answer tool jobs.

Publishing was tested with the same distribution on 2026-12-07, into a
Garage store on the same machine: the build from nothing and a mass rebuild
of 1,921 packages, once without publishing and once with it. The machine was
short of memory and swapping in both runs, so only the two runs can be
compared with each other.

| | Without publishing | With publishing |
|---|---|---|
| Build from nothing, 10,000 builds | 437 s | 432 s |
| Mass rebuild, 9,605 builds | 436 s | 447 s |
| Time in reconciler steps: publishing builds, indexes, queueing | 127 s, 31 s, 251 s | 130 s, 31 s, 253 s |

- The publisher stored 39,229 objects (70 MB) for 20,298 jobs, in 41 s of
  work spread over the two phases. Its longest step took 2 s, and no step
  left more than 150 jobs waiting for the next.
- Afterwards no job was unpublished. Of 1,500 jobs picked at random, every
  one had its record and its whole log in the store.
- The distribution document for 2,000 packages on 5 targets is 625 kB.
- Not measured: a store that is far away. Each object is one request on
  its own connection, eight at a time, so a slow store makes the site fall
  behind; it does not slow the reconciler.

### The core of a distribution, as packages

The reconciler has built the core of Rolling from a rosdistro made for
the test: the 350 packages of the 105 repositories of the core
workspace, each at the version of its newest Rolling release and built
from the tag of that version, with no release repository and no patch.
It ran from 2026-12-09 to 2026-12-11 on one machine with 4 cores and
8 GB of memory, which held the coordinator, PostgreSQL 17 and two
workers.

| | Ubuntu 26.04 amd64 | AlmaLinux 10 amd64 |
|---|---|---|
| ROS packages published, of 350 | 350 | 350 |
| Tool packages and binaries published beside them | 31 tools, Connext | 2 tools |
| Time in the jobs of the builds that are published | 9.2 hours | 5.5 hours |
| Longest build | Fast DDS, 34 minutes | zenoh_cpp_vendor, 11 minutes |
| Packages with documentation, of 350 | 338 | Not built there |
| Every package the repository lists installs together | Yes, simulated: all 350 | Yes, simulated: all 700 package files |
| Talker and listener, C++ and Python, in a new container | 11 of 11 messages, Cyclone DDS and Fast DDS | 11 of 11 messages, Cyclone DDS and Fast DDS |

- The container for the last two rows had the distribution's own
  package sources and the testing stage of the repository, and nothing
  else. On AlmaLinux the distribution's own means CRB and EPEL too:
  ROS packages need what only those have.
- The builds did not run the packages' tests.
- Of the 12 packages without documentation, 9 fail in rosdoc2 0.2.1,
  the newest version that has a tag: iceoryx_hoofs, rviz_common and
  seven packages of geometry2. The existing build farm runs the rosdoc2
  of its main branch, which is not a release and so not a tool here
  yet. Run by hand in the job image, that one documents tf2 and
  tf2_ros_py and fails on iceoryx_hoofs, for which the existing farm
  has no pages either; the others were not tried. Three packages were
  built before a fault in the documentation step was mended, and get
  theirs when they are built again.
- Not done: any target on another architecture, and a rebuild of
  everything on the job images that hold no tools.

### What has been tested where

| Runtime | Status |
|---|---|
| Podman on Linux | Tested |
| Docker on Linux | Run by the GitHub workflow |
| Docker on Windows 11, Windows containers with process isolation | Tested |
| PostgreSQL 17 | Tested |
| Garage 2.1.0 as the store that is published to | Tested |
| The site in Firefox, from that store | Looked at by hand; the controls are tested by a script that drives Firefox, which is not in this repository |
| OpenTelemetry Collector 0.115.1 as the metrics backend | Tested |
| Alerts to a webhook over plain HTTP and over HTTPS | Tested, with a receiver written for the test |
| Alerts to any real service | Not tested |
| The admin API over TLS, with `ci-admin` | Tested, with a certificate made for the tests |
| The admin API reached from the internet | Not tested: only from this machine |
| Health sampling on Linux | Tested |
| Health sampling on Windows, through PowerShell | Not run on Windows; only the reading of its output is tested |

On Windows there is no test Dockerfile yet. The tests run on the host:

```
$env:CI_CONTAINER_RUNTIME = "npipe:////./pipe/docker_engine"
$env:CI_POSTGRES_URL = "postgres://user:password@host:5432/postgres"
cargo build --workspace
cargo test --workspace
```

## License

Apache-2.0. See [LICENSE](LICENSE).

The site's tab icon, `site/icon.png`, is the ROS infrastructure logo,
taken unchanged from
[openrobotics/artwork](https://github.com/openrobotics/artwork)
(`orgunits/ros-infrastructure.png`). It is not under Apache-2.0: it is licensed under
[CC BY-NC 4.0](http://creativecommons.org/licenses/by-nc/4.0/) and is
subject to the ROS trademark policy.
