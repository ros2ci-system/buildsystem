// Copyright 2026 The ros2ci authors
// SPDX-License-Identifier: Apache-2.0

//! Samples the health of the machine a program runs on: how full its
//! disks are, how much memory is free, and how busy it is.
//!
//! Nothing here calls the operating system directly. On Linux the
//! numbers are read from `/proc`, and the space on a disk is asked of
//! `df`, which every Unix has. Where there is no `df`, as on Windows,
//! one PowerShell command is asked for all of it. A number that cannot
//! be had is left out; a sample is never an error.

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use ci_json::Value;

/// The space on the file system that holds a path.
#[derive(Debug, Clone, PartialEq)]
pub struct Disk {
    pub path: String,
    pub total_bytes: u64,
    /// What a program without special rights can still write.
    pub free_bytes: u64,
}

/// One sample. A field is `None` where the machine does not say.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Sample {
    pub cpus: Option<u64>,
    /// The load average over the last minute. Unix only.
    pub load1: Option<f64>,
    /// How busy the processors are, in percent. Windows only.
    pub cpu_percent: Option<f64>,
    pub memory_total_bytes: Option<u64>,
    pub memory_available_bytes: Option<u64>,
    pub disks: Vec<Disk>,
}

impl Sample {
    /// The sample as it is sent and stored.
    pub fn to_json(&self) -> Value {
        let whole = |n: Option<u64>| n.map_or(Value::Null, |n| Value::Int(n as i64));
        let real = |n: Option<f64>| n.map_or(Value::Null, Value::Float);
        Value::object([
            ("cpus", whole(self.cpus)),
            ("load1", real(self.load1)),
            ("cpu_percent", real(self.cpu_percent)),
            ("memory_total_bytes", whole(self.memory_total_bytes)),
            ("memory_available_bytes", whole(self.memory_available_bytes)),
            (
                "disks",
                Value::Array(
                    self.disks
                        .iter()
                        .map(|disk| {
                            Value::object([
                                ("path", Value::from(disk.path.as_str())),
                                ("total_bytes", Value::Int(disk.total_bytes as i64)),
                                ("free_bytes", Value::Int(disk.free_bytes as i64)),
                            ])
                        })
                        .collect(),
                ),
            ),
        ])
    }
}

/// Samples this machine, and the disks that hold `paths`.
pub fn sample(paths: &[PathBuf]) -> Sample {
    let mut sample = Sample {
        cpus: thread::available_parallelism().ok().map(|n| n.get() as u64),
        ..Sample::default()
    };
    if let Ok(text) = std::fs::read_to_string("/proc/loadavg") {
        sample.load1 = parse_loadavg(&text);
    }
    if let Ok(text) = std::fs::read_to_string("/proc/meminfo") {
        (sample.memory_total_bytes, sample.memory_available_bytes) = parse_meminfo(&text);
    }
    let mut without_df = false;
    for path in paths {
        match run("df", |c| c.arg("-Pk").arg(path)) {
            Some(text) => sample.disks.extend(parse_df(&text, path)),
            None => without_df = true,
        }
    }
    if cfg!(windows) && (without_df || sample.memory_total_bytes.is_none()) {
        if let Some(text) = run("powershell", |c| {
            c.args(["-NoProfile", "-NonInteractive", "-Command", POWERSHELL])
                .env("CI_HEALTH_PATHS", joined(paths))
        }) {
            parse_powershell(&text, &mut sample);
        }
    }
    sample
}

/// The memory this process holds, where the system says.
pub fn process_memory_bytes() -> Option<u64> {
    let text = std::fs::read_to_string("/proc/self/status").ok()?;
    let line = text.lines().find(|line| line.starts_with("VmRSS:"))?;
    kilobytes(line)
}

/// Prints one `name=value` line for each number. The paths come in a
/// variable of the environment, one per line, so that none of their
/// characters is read as part of the command.
const POWERSHELL: &str = "\
$ErrorActionPreference = 'SilentlyContinue'
$o = Get-CimInstance Win32_OperatingSystem
'memory_total=' + ([int64]$o.TotalVisibleMemorySize * 1024)
'memory_available=' + ([int64]$o.FreePhysicalMemory * 1024)
'cpu_percent=' + (Get-CimInstance Win32_Processor | Measure-Object -Property LoadPercentage -Average).Average
foreach ($p in ($env:CI_HEALTH_PATHS -split [char]10)) {
  if ($p) {
    $d = (Get-Item -LiteralPath $p).PSDrive
    if ($d) { 'disk=' + $d.Free + ' ' + ($d.Free + $d.Used) + ' ' + $p }
  }
}
";

fn joined(paths: &[PathBuf]) -> String {
    paths
        .iter()
        .map(|path| path.display().to_string())
        .collect::<Vec<_>>()
        .join("\n")
}

/// Runs a program and returns what it printed, or `None` if it could
/// not be run or failed.
fn run(program: &str, arguments: impl FnOnce(&mut Command) -> &mut Command) -> Option<String> {
    let mut command = Command::new(program);
    arguments(&mut command)
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        // Numbers are parsed, so they must not follow the user's language.
        .env("LC_ALL", "C");
    let output = command.output().ok()?;
    output
        .status
        .success()
        .then(|| String::from_utf8_lossy(&output.stdout).into_owned())
}

fn parse_loadavg(text: &str) -> Option<f64> {
    text.split_whitespace()
        .next()?
        .parse()
        .ok()
        .filter(|n: &f64| n.is_finite() && *n >= 0.0)
}

/// The number of a line such as `MemTotal:  8114868 kB`, in bytes.
fn kilobytes(line: &str) -> Option<u64> {
    let mut words = line.split_whitespace().skip(1);
    let number: u64 = words.next()?.parse().ok()?;
    (words.next() == Some("kB")).then(|| number.saturating_mul(1024))
}

/// The total and the available memory.
fn parse_meminfo(text: &str) -> (Option<u64>, Option<u64>) {
    let find = |name: &str| {
        text.lines()
            .find(|line| line.starts_with(name))
            .and_then(kilobytes)
    };
    (find("MemTotal:"), find("MemAvailable:"))
}

/// Reads what `df -Pk <path>` printed: a heading, then one line whose
/// second and fourth words are the size and the space available, in
/// units of 1024 bytes. The name of the device, the first word, may not
/// hold a space in this format, but the place it is mounted at may,
/// which is why the words are counted from the front.
fn parse_df(text: &str, path: &Path) -> Option<Disk> {
    let line = text.lines().nth(1)?;
    let mut words = line.split_whitespace();
    let total: u64 = words.nth(1)?.parse().ok()?;
    let free: u64 = words.nth(1)?.parse().ok()?;
    Some(Disk {
        path: path.display().to_string(),
        total_bytes: total.saturating_mul(1024),
        free_bytes: free.saturating_mul(1024).min(total.saturating_mul(1024)),
    })
}

fn parse_powershell(text: &str, sample: &mut Sample) {
    for line in text.lines() {
        let Some((name, value)) = line.trim().split_once('=') else {
            continue;
        };
        match name {
            "memory_total" => sample.memory_total_bytes = value.parse().ok(),
            "memory_available" => sample.memory_available_bytes = value.parse().ok(),
            "cpu_percent" => {
                sample.cpu_percent = value
                    .replace(',', ".")
                    .parse()
                    .ok()
                    .filter(|n: &f64| (0.0..=100.0).contains(n))
            }
            "disk" => {
                let mut words = value.splitn(3, ' ');
                let free = words.next().and_then(|w| w.parse::<u64>().ok());
                let total = words.next().and_then(|w| w.parse::<u64>().ok());
                if let (Some(free), Some(total), Some(path)) = (free, total, words.next()) {
                    sample.disks.push(Disk {
                        path: path.to_string(),
                        total_bytes: total,
                        free_bytes: free.min(total),
                    });
                }
            }
            _ => {}
        }
    }
}

/// Samples in a thread of its own, so that a disk that does not answer
/// holds up nothing else.
#[derive(Clone)]
pub struct Monitor {
    latest: Arc<Mutex<Option<Sample>>>,
}

impl Monitor {
    /// Starts sampling now and then every `interval`.
    pub fn start(paths: Vec<PathBuf>, interval: Duration) -> Monitor {
        let monitor = Monitor {
            latest: Arc::new(Mutex::new(None)),
        };
        let latest = Arc::clone(&monitor.latest);
        thread::spawn(move || loop {
            let taken = sample(&paths);
            *latest.lock().unwrap_or_else(|e| e.into_inner()) = Some(taken);
            thread::sleep(interval);
        });
        monitor
    }

    /// The newest sample, if there is one that was not taken before.
    pub fn take(&self) -> Option<Sample> {
        self.latest.lock().unwrap_or_else(|e| e.into_inner()).take()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_load_is_the_first_number() {
        assert_eq!(parse_loadavg("0.97 0.51 0.25 1/1110 2665118\n"), Some(0.97));
        assert_eq!(parse_loadavg(""), None);
        assert_eq!(parse_loadavg("busy 1 2"), None);
    }

    #[test]
    fn memory_is_read_in_bytes() {
        let text = "MemTotal:        8114868 kB\nMemFree:          154000 kB\n\
                    MemAvailable:     815552 kB\nBuffers:            1000 kB\n";
        assert_eq!(
            parse_meminfo(text),
            (Some(8_114_868 * 1024), Some(815_552 * 1024))
        );
        // An old kernel has no MemAvailable. Nothing is made up for it.
        assert_eq!(
            parse_meminfo("MemTotal: 100 kB\nMemFree: 10 kB\n"),
            (Some(102_400), None)
        );
        assert_eq!(parse_meminfo("MemTotal: many kB\n"), (None, None));
    }

    #[test]
    fn the_space_on_a_disk() {
        let text = "Filesystem     1024-blocks    Used Available Capacity Mounted on\n\
                    tmpfs              4057436 2232132   1825304      56% /tmp\n";
        assert_eq!(
            parse_df(text, Path::new("/tmp/work")),
            Some(Disk {
                path: "/tmp/work".to_string(),
                total_bytes: 4_057_436 * 1024,
                free_bytes: 1_825_304 * 1024,
            })
        );
        // A place with a space in its name.
        let text = "Filesystem 1024-blocks Used Available Capacity Mounted on\n\
                    /dev/sda1 1000 990 10 99% /mnt/my disk\n";
        let disk = parse_df(text, Path::new("/mnt/my disk/x")).unwrap();
        assert_eq!((disk.total_bytes, disk.free_bytes), (1_024_000, 10_240));
        assert_eq!(parse_df("Filesystem\n", Path::new("/")), None);
        assert_eq!(
            parse_df("heading\nnot numbers at all\n", Path::new("/")),
            None
        );
    }

    #[test]
    fn what_powershell_prints() {
        let text = "memory_total=17179869184\r\nmemory_available=8589934592\r\n\
                    cpu_percent=12,5\r\ndisk=1000 4000 C:\\ci work\r\nnoise\r\n";
        let mut sample = Sample::default();
        parse_powershell(text, &mut sample);
        assert_eq!(sample.memory_total_bytes, Some(17_179_869_184));
        assert_eq!(sample.memory_available_bytes, Some(8_589_934_592));
        assert_eq!(sample.cpu_percent, Some(12.5));
        assert_eq!(
            sample.disks,
            vec![Disk {
                path: "C:\\ci work".to_string(),
                total_bytes: 4000,
                free_bytes: 1000,
            }]
        );
    }

    #[test]
    fn this_machine_can_be_sampled() {
        let taken = sample(&[std::env::temp_dir()]);
        assert!(taken.cpus.is_some());
        if cfg!(target_os = "linux") {
            assert!(taken.load1.is_some());
            assert!(taken.memory_total_bytes.unwrap() > 0);
            assert_eq!(taken.disks.len(), 1);
            assert!(taken.disks[0].total_bytes >= taken.disks[0].free_bytes);
        }
        let json = taken.to_json().to_json();
        assert!(json.contains("\"disks\""), "{json}");
    }
}
