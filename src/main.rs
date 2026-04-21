use anyhow::{bail, Context, Result};
use clap::Parser;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use signal_hook::{
    consts::{SIGINT, SIGTERM},
    iterator::Signals,
};
use std::{
    collections::{BTreeMap, HashSet},
    env,
    ffi::{OsStr, OsString},
    fs::{self, File, OpenOptions},
    io,
    os::{
        fd::AsRawFd,
        unix::{
            fs::PermissionsExt,
            process::{CommandExt, ExitStatusExt},
        },
    },
    path::{Path, PathBuf},
    process::{self, Child, Command, ExitStatus},
    sync::{
        atomic::{AtomicI32, Ordering},
        Arc,
    },
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

const DEFAULT_STATE_DIR: &str = "/tmp/trafficcontrol";
const DEFAULT_STATUS_INTERVAL: f64 = 30.0;
const DEFAULT_RESOURCE_ENV: &str = "CUDA_VISIBLE_DEVICES";
const PROXY_SUFFIX: &str = ".trafficcontrol-real";
const PROXY_MARKER: &str = "# trafficcontrol proxy wrapper";
const ACTIVE_ENV: &str = "TRAFFICCONTROL_ACTIVE";
const TIMEOUT_EXIT_CODE: i32 = 124;
const TIMEOUT_KILL_GRACE_SECONDS: f64 = 5.0;

type JsonMap = BTreeMap<String, Value>;

#[derive(Debug, Clone)]
struct JobInfo {
    job_id: String,
    seq: u64,
}

#[derive(Debug, Clone, Copy)]
enum Interrupted {
    Signal(i32),
}

#[derive(Debug, Parser)]
#[command(
    name = "trafficcontrol",
    about = "FIFO local traffic coordinator for benchmark commands."
)]
struct RunArgs {
    #[arg(long, env = "TRAFFICCONTROL_SLOTS", default_value = "1")]
    slots: usize,

    #[arg(long, env = "TRAFFICCONTROL_STATE_DIR", default_value = DEFAULT_STATE_DIR)]
    state_dir: PathBuf,

    #[arg(long, env = "TRAFFICCONTROL_POLL_INTERVAL", default_value = "1.0")]
    poll_interval: f64,

    #[arg(
        long,
        env = "TRAFFICCONTROL_RESOURCE_ENV",
        default_value = DEFAULT_RESOURCE_ENV,
        help = "Environment variable whose current value defines the resource bucket. Default: CUDA_VISIBLE_DEVICES."
    )]
    resource_env: String,

    #[arg(
        long,
        env = "TRAFFICCONTROL_TIMEOUT",
        default_value = "90.0",
        help = "Maximum child runtime in seconds after slot admission. Default: 90 seconds."
    )]
    timeout: f64,

    #[arg(long)]
    verbose: bool,

    #[arg(
        required = true,
        trailing_var_arg = true,
        allow_hyphen_values = true,
        help = "Command to execute. Prefix with -- when needed."
    )]
    command: Vec<OsString>,
}

#[derive(Debug, Parser)]
#[command(
    name = "trafficcontrol install-proxy",
    about = "Install a wrapper that routes a program through trafficcontrol when TRAFFIC_CONTROL_ENABLED=1."
)]
struct InstallProxyArgs {
    target: PathBuf,
}

struct ExclusiveLock {
    file: File,
}

impl ExclusiveLock {
    fn acquire(path: &Path) -> Result<Self> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .open(path)
            .with_context(|| format!("failed to open lock file {}", path.display()))?;
        let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX) };
        if rc != 0 {
            return Err(io::Error::last_os_error()).context("failed to acquire file lock");
        }
        Ok(Self { file })
    }
}

impl Drop for ExclusiveLock {
    fn drop(&mut self) {
        unsafe {
            libc::flock(self.file.as_raw_fd(), libc::LOCK_UN);
        }
    }
}

struct TrafficControl {
    state_root: PathBuf,
    slots: usize,
    poll_interval: Duration,
    timeout: Option<Duration>,
    resource_env: String,
    resource_value: String,
    resource_key: String,
    verbose: bool,
    status_interval: Duration,
    resources_dir: PathBuf,
    state_dir: PathBuf,
    jobs_dir: PathBuf,
    slots_dir: PathBuf,
    lock_path: PathBuf,
    counter_path: PathBuf,
    child: Option<Child>,
    running_slot: Option<usize>,
    job_path: Option<PathBuf>,
    job_id: Option<String>,
    timed_out: bool,
    timed_out_at: Option<f64>,
    cleaned: bool,
}

impl TrafficControl {
    fn new(
        state_dir: PathBuf,
        slots: usize,
        poll_interval: Duration,
        timeout: Option<Duration>,
        resource_env: String,
        verbose: bool,
    ) -> Result<Self> {
        let resource_value = env::var(&resource_env).unwrap_or_default();
        let resource_key = hash_resource_key(&resource_env, &resource_value);
        let status_interval = Duration::from_secs_f64(env_f64_or_default(
            "TRAFFICCONTROL_STATUS_INTERVAL",
            DEFAULT_STATUS_INTERVAL,
        )?);
        let resources_dir = state_dir.join("resources");
        let resource_state_dir = resources_dir.join(&resource_key);
        let jobs_dir = resource_state_dir.join("jobs");
        let slots_dir = resource_state_dir.join("slots");
        let lock_path = resource_state_dir.join("lock");
        let counter_path = resource_state_dir.join("counter");

        Ok(Self {
            state_root: state_dir,
            slots,
            poll_interval,
            timeout,
            resource_env,
            resource_value,
            resource_key,
            verbose,
            status_interval,
            resources_dir,
            state_dir: resource_state_dir,
            jobs_dir,
            slots_dir,
            lock_path,
            counter_path,
            child: None,
            running_slot: None,
            job_path: None,
            job_id: None,
            timed_out: false,
            timed_out_at: None,
            cleaned: false,
        })
    }

    fn log(&self, message: &str) {
        if self.verbose {
            eprintln!("{message}");
        }
    }

    fn status(message: &str) {
        eprintln!("[trafficcontrol] {message}");
    }

    fn ensure_layout(&self) -> Result<()> {
        fs::create_dir_all(&self.state_root)
            .with_context(|| format!("failed to create {}", self.state_root.display()))?;
        fs::create_dir_all(&self.resources_dir)
            .with_context(|| format!("failed to create {}", self.resources_dir.display()))?;
        fs::create_dir_all(&self.state_dir)
            .with_context(|| format!("failed to create {}", self.state_dir.display()))?;
        fs::create_dir_all(&self.jobs_dir)
            .with_context(|| format!("failed to create {}", self.jobs_dir.display()))?;
        fs::create_dir_all(&self.slots_dir)
            .with_context(|| format!("failed to create {}", self.slots_dir.display()))?;

        OpenOptions::new()
            .create(true)
            .write(true)
            .open(&self.lock_path)
            .with_context(|| format!("failed to touch {}", self.lock_path.display()))?;

        Ok(())
    }

    fn with_lock<T, F>(&self, func: F) -> Result<T>
    where
        F: FnOnce() -> Result<T>,
    {
        let _lock = ExclusiveLock::acquire(&self.lock_path)?;
        func()
    }

    fn enqueue(&mut self, argv: &[OsString]) -> Result<()> {
        self.ensure_layout()?;

        let (seq, job_id) = self.with_lock(|| {
            let seq = self.next_sequence_unlocked()?;
            let hostname = hostname_string()?;
            let job_id = format!("{seq:09}-{hostname}-{}", process::id());
            let job_path = self.jobs_dir.join(&job_id);
            fs::create_dir(&job_path)
                .with_context(|| format!("failed to create {}", job_path.display()))?;

            let mut job_data = JsonMap::new();
            job_data.insert("argv".into(), json!(argv_to_strings(argv)));
            job_data.insert("created_at".into(), json!(now_secs()));
            job_data.insert("cwd".into(), json!(path_to_string(&env::current_dir()?)));
            job_data.insert("hostname".into(), json!(hostname));
            job_data.insert("job_id".into(), json!(job_id));
            job_data.insert("pid".into(), json!(process::id()));
            job_data.insert("resource_env".into(), json!(self.resource_env));
            job_data.insert("resource_key".into(), json!(self.resource_key));
            job_data.insert("seq".into(), json!(seq));
            job_data.insert("status".into(), json!("queued"));
            if let Some(timeout) = self.timeout {
                job_data.insert("timeout_seconds".into(), json!(timeout.as_secs_f64()));
            }
            self.write_json(&job_path.join("job.json"), &job_data)?;

            Ok((seq, job_id))
        })?;

        self.job_id = Some(job_id.clone());
        self.job_path = Some(self.jobs_dir.join(&job_id));
        self.log(&format!(
            "using bucket env={} value={} key={} state={} slots={}",
            shell_quote(&self.resource_env),
            shell_quote(&self.resource_value),
            self.resource_key,
            self.state_dir.display(),
            self.slots
        ));
        self.log(&format!("queued {job_id} (seq={seq})"));
        Ok(())
    }

    fn next_sequence_unlocked(&self) -> Result<u64> {
        let current = match fs::read_to_string(&self.counter_path) {
            Ok(raw) => {
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    0
                } else {
                    trimmed.parse::<u64>().with_context(|| {
                        format!(
                            "invalid counter contents in {}",
                            self.counter_path.display()
                        )
                    })?
                }
            }
            Err(err) if err.kind() == io::ErrorKind::NotFound => 0,
            Err(err) => {
                return Err(err)
                    .with_context(|| format!("failed to read {}", self.counter_path.display()))
            }
        };

        let next_seq = current + 1;
        write_atomic(&self.counter_path, format!("{next_seq}\n").as_bytes())
            .with_context(|| format!("failed to update {}", self.counter_path.display()))?;
        Ok(next_seq)
    }

    fn wait_for_slot(&mut self, signals: &AtomicI32) -> Result<Result<usize, Interrupted>> {
        let mut next_status_at = Instant::now() + self.status_interval;

        loop {
            if let Some(signal) = pending_signal(signals) {
                return Ok(Err(Interrupted::Signal(signal)));
            }

            let (slot_index, position, ahead_count) =
                self.with_lock(|| self.try_claim_slot_unlocked())?;
            if let Some(slot_index) = slot_index {
                let job_id = self.job_id.as_deref().unwrap_or_default();
                self.running_slot = Some(slot_index);
                self.log(&format!(
                    "starting {job_id} in slot {slot_index} (queue position was {position})"
                ));
                return Ok(Ok(slot_index));
            }

            if Instant::now() >= next_status_at {
                Self::status(&wait_status_message(&self.resource_env, ahead_count));
                next_status_at = Instant::now() + self.status_interval;
            }

            thread::sleep(self.poll_interval);
        }
    }

    fn try_claim_slot_unlocked(&self) -> Result<(Option<usize>, usize, usize)> {
        self.reap_stale_running_jobs_unlocked()?;

        let mut queued_jobs = self.list_jobs_with_status_unlocked("queued")?;
        queued_jobs.sort_by_key(|job| job.seq);

        let job_id = self.job_id.as_deref().context("missing job id")?;
        let position = queued_jobs
            .iter()
            .position(|job| job.job_id == job_id)
            .with_context(|| format!("job disappeared from queue: {job_id}"))?;

        let free_slots = self.free_slot_indices_unlocked()?;
        let occupied_slots = self.slots.saturating_sub(free_slots.len());
        let ahead_count = occupied_slots + position;

        if free_slots.is_empty() || position >= free_slots.len() {
            return Ok((None, position, ahead_count));
        }

        let slot_index = free_slots[0];
        let job_path = self.job_path.as_deref().context("missing job path")?;
        let mut updates = JsonMap::new();
        updates.insert("slot".into(), json!(slot_index));
        updates.insert("started_at".into(), json!(now_secs()));
        self.transition_job_status_unlocked(job_path, "queued", "running", updates)?;

        let mut slot_data = JsonMap::new();
        slot_data.insert("claimed_at".into(), json!(now_secs()));
        slot_data.insert("hostname".into(), json!(hostname_string()?));
        slot_data.insert("job_id".into(), json!(job_id));
        slot_data.insert("pid".into(), json!(process::id()));
        self.write_json(
            &self.slots_dir.join(format!("{slot_index}.json")),
            &slot_data,
        )?;

        Ok((Some(slot_index), position, ahead_count))
    }

    fn reap_stale_running_jobs_unlocked(&self) -> Result<()> {
        for slot_file in sorted_children(&self.slots_dir)? {
            if slot_file.extension() != Some(OsStr::new("json")) {
                continue;
            }

            let slot_data = self.read_json(&slot_file)?;
            let pid = slot_data
                .get("pid")
                .and_then(Value::as_i64)
                .map(|value| value as i32);
            let job_id = slot_data.get("job_id").and_then(Value::as_str);
            let (Some(pid), Some(job_id)) = (pid, job_id) else {
                continue;
            };

            if pid_alive(pid) {
                continue;
            }

            let job_path = self.jobs_dir.join(job_id);
            if job_path.exists() && self.read_status(&job_path)? == "running" {
                let mut updates = JsonMap::new();
                updates.insert("abandoned_at".into(), json!(now_secs()));
                self.transition_job_status_unlocked(&job_path, "running", "abandoned", updates)?;
            }

            remove_file_ignore_not_found(&slot_file)?;
        }

        Ok(())
    }

    fn free_slot_indices_unlocked(&self) -> Result<Vec<usize>> {
        let mut occupied = HashSet::new();
        for slot_file in sorted_children(&self.slots_dir)? {
            if slot_file.extension() != Some(OsStr::new("json")) {
                continue;
            }

            if let Some(stem) = slot_file.file_stem().and_then(OsStr::to_str) {
                if let Ok(index) = stem.parse::<usize>() {
                    occupied.insert(index);
                }
            }
        }

        Ok((0..self.slots)
            .filter(|index| !occupied.contains(index))
            .collect())
    }

    fn list_jobs_with_status_unlocked(&self, status: &str) -> Result<Vec<JobInfo>> {
        let mut jobs = Vec::new();

        for job_path in sorted_children(&self.jobs_dir)? {
            if !job_path.is_dir() {
                continue;
            }

            let data = self.read_json(&job_path.join("job.json"))?;
            if data.get("status").and_then(Value::as_str) != Some(status) {
                continue;
            }

            let job_id = data
                .get("job_id")
                .and_then(Value::as_str)
                .context("job json missing job_id")?
                .to_owned();
            let seq = data
                .get("seq")
                .and_then(Value::as_u64)
                .context("job json missing seq")?;
            jobs.push(JobInfo { job_id, seq });
        }

        Ok(jobs)
    }

    fn run_command(
        &mut self,
        argv: &[OsString],
        signals: &AtomicI32,
    ) -> Result<Result<i32, Interrupted>> {
        let running_slot = self.running_slot.context("missing running slot")?;
        let job_id = self.job_id.clone().unwrap_or_default();
        let program = argv.first().context("missing command to execute")?;

        let mut command = Command::new(program);
        if argv.len() > 1 {
            command.args(&argv[1..]);
        }
        command.env("TRAFFICCONTROL_SLOT", running_slot.to_string());
        command.env("TRAFFICCONTROL_JOB_ID", &job_id);
        command.env("TRAFFICCONTROL_STATE_DIR", path_to_string(&self.state_root));
        command.env(ACTIVE_ENV, "1");

        unsafe {
            command.pre_exec(|| {
                if libc::setsid() == -1 {
                    return Err(io::Error::last_os_error());
                }
                Ok(())
            });
        }

        self.child = Some(
            command
                .spawn()
                .with_context(|| format!("failed to spawn {}", shell_join(argv)))?,
        );

        let result = self.wait_for_child(signals);
        self.child = None;
        result
    }

    fn wait_for_child(&mut self, signals: &AtomicI32) -> Result<Result<i32, Interrupted>> {
        let started_at = Instant::now();

        loop {
            if let Some(status) = self
                .child
                .as_mut()
                .context("missing child process")?
                .try_wait()
                .context("failed while waiting for child")?
            {
                return Ok(Ok(exit_status_code(status)));
            }

            if let Some(signal) = pending_signal(signals) {
                self.signal_child_group(signal)?;
                return Ok(Err(Interrupted::Signal(signal)));
            }

            if let Some(timeout) = self.timeout {
                if started_at.elapsed() >= timeout {
                    self.timed_out = true;
                    self.timed_out_at = Some(now_secs());
                    self.log(&format!(
                        "timing out {} after {:.3}s in slot {}",
                        self.job_id.as_deref().unwrap_or_default(),
                        timeout.as_secs_f64(),
                        self.running_slot.unwrap_or_default()
                    ));
                    self.terminate_child_group_for_timeout()?;
                    return Ok(Ok(TIMEOUT_EXIT_CODE));
                }
            }

            thread::sleep(Duration::from_millis(100));
        }
    }

    fn finalize(&mut self, return_code: i32) -> Result<()> {
        let Some(job_path) = self.job_path.clone() else {
            return Ok(());
        };

        let running_slot = self.running_slot;
        let timed_out = self.timed_out;
        let timed_out_at = self.timed_out_at;

        self.with_lock(|| {
            if let Some(slot_index) = running_slot {
                remove_file_ignore_not_found(&self.slots_dir.join(format!("{slot_index}.json")))?;
            }

            let current_status = self.read_status(&job_path)?;
            if current_status == "running" {
                let (new_status, updates) = if timed_out {
                    let mut updates = JsonMap::new();
                    updates.insert("finished_at".into(), json!(now_secs()));
                    updates.insert("return_code".into(), json!(return_code));
                    updates.insert(
                        "timed_out_at".into(),
                        json!(timed_out_at.unwrap_or_else(now_secs)),
                    );
                    ("timed_out", updates)
                } else {
                    let mut updates = JsonMap::new();
                    updates.insert("finished_at".into(), json!(now_secs()));
                    updates.insert("return_code".into(), json!(return_code));
                    (if return_code == 0 { "done" } else { "failed" }, updates)
                };
                self.transition_job_status_unlocked(&job_path, "running", new_status, updates)?;
            } else if current_status == "queued" {
                let mut updates = JsonMap::new();
                updates.insert("finished_at".into(), json!(now_secs()));
                updates.insert("return_code".into(), json!(return_code));
                self.transition_job_status_unlocked(&job_path, "queued", "cancelled", updates)?;
            }

            Ok(())
        })?;

        self.cleaned = true;
        Ok(())
    }

    fn transition_job_status_unlocked(
        &self,
        job_path: &Path,
        expected: &str,
        new: &str,
        updates: JsonMap,
    ) -> Result<()> {
        let mut data = self.read_json(&job_path.join("job.json"))?;
        let current = data.get("status").and_then(Value::as_str);
        if current != Some(expected) {
            bail!(
                "expected job {} to be {}, found {}",
                job_path.display(),
                expected,
                current.unwrap_or("<missing>")
            );
        }
        data.insert("status".into(), json!(new));
        data.extend(updates);
        self.write_json(&job_path.join("job.json"), &data)?;
        Ok(())
    }

    fn read_status(&self, job_path: &Path) -> Result<String> {
        self.read_json(&job_path.join("job.json"))?
            .get("status")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned)
            .context("job json missing status")
    }

    fn write_json(&self, path: &Path, payload: &JsonMap) -> Result<()> {
        let serialized =
            serde_json::to_string_pretty(payload).context("failed to serialize json payload")?;
        let mut bytes = serialized.into_bytes();
        bytes.push(b'\n');
        write_atomic(path, &bytes).with_context(|| format!("failed to write {}", path.display()))
    }

    fn read_json(&self, path: &Path) -> Result<JsonMap> {
        let contents = fs::read_to_string(path)
            .with_context(|| format!("failed to read {}", path.display()))?;
        serde_json::from_str::<JsonMap>(&contents)
            .with_context(|| format!("failed to parse json from {}", path.display()))
    }

    fn signal_child_group(&self, signal: i32) -> Result<()> {
        let Some(child) = self.child.as_ref() else {
            return Ok(());
        };
        let rc = unsafe { libc::killpg(child.id() as i32, signal) };
        if rc == 0 {
            return Ok(());
        }
        match io::Error::last_os_error().raw_os_error() {
            Some(code) if code == libc::ESRCH => Ok(()),
            _ => Err(io::Error::last_os_error()).context("failed to signal child process group"),
        }
    }

    fn terminate_child_group_for_timeout(&mut self) -> Result<()> {
        self.signal_child_group(SIGTERM)?;

        let deadline = Instant::now() + Duration::from_secs_f64(TIMEOUT_KILL_GRACE_SECONDS);
        loop {
            if self
                .child
                .as_mut()
                .context("missing child process")?
                .try_wait()
                .context("failed while waiting for timed out child")?
                .is_some()
            {
                return Ok(());
            }
            if Instant::now() >= deadline {
                break;
            }
            thread::sleep(Duration::from_millis(100));
        }

        self.log(&format!(
            "forcing kill for {} after {:.3}s grace period",
            self.job_id.as_deref().unwrap_or_default(),
            TIMEOUT_KILL_GRACE_SECONDS
        ));
        self.signal_child_group(libc::SIGKILL)?;
        let _ = self
            .child
            .as_mut()
            .context("missing child process")?
            .wait()
            .context("failed to reap child after SIGKILL")?;
        Ok(())
    }
}

impl Drop for TrafficControl {
    fn drop(&mut self) {
        if !self.cleaned && self.job_path.is_some() {
            let _ = self.finalize(128 + SIGTERM);
        }
    }
}

fn parse_run_args(argv: &[OsString]) -> RunArgs {
    let mut args = RunArgs::parse_from(
        std::iter::once(OsString::from("trafficcontrol")).chain(argv.iter().cloned()),
    );
    if matches!(args.command.first(), Some(value) if value == OsStr::new("--")) {
        args.command.remove(0);
    }
    args
}

fn parse_install_proxy_args(argv: &[OsString]) -> InstallProxyArgs {
    InstallProxyArgs::parse_from(
        std::iter::once(OsString::from("trafficcontrol install-proxy")).chain(argv.iter().cloned()),
    )
}

fn install_proxy(target: &Path) -> Result<i32> {
    let target_path = expand_and_absolute(target);
    let metadata = fs::symlink_metadata(&target_path)
        .with_context(|| format!("target does not exist: {}", target_path.display()))?;

    let is_directory = if metadata.file_type().is_symlink() {
        fs::metadata(&target_path)
            .map(|value| value.is_dir())
            .unwrap_or(false)
    } else {
        metadata.is_dir()
    };
    if is_directory {
        bail!(
            "target must be a file or symlink: {}",
            target_path.display()
        );
    }

    let real_path = target_path.with_file_name(format!(
        "{}{}",
        target_path
            .file_name()
            .and_then(OsStr::to_str)
            .context("target path is missing a filename")?,
        PROXY_SUFFIX
    ));
    if fs::symlink_metadata(&real_path).is_ok() {
        bail!("proxy backup already exists: {}", real_path.display());
    }

    let original_mode = if metadata.file_type().is_symlink() {
        fs::metadata(&target_path)
            .with_context(|| format!("failed to stat {}", target_path.display()))?
            .permissions()
            .mode()
    } else {
        metadata.permissions().mode()
    };
    let trafficcontrol_path = fs::canonicalize(env::current_exe()?)
        .context("failed to resolve trafficcontrol executable path")?;
    let wrapper = render_proxy_script(&trafficcontrol_path, &target_path, &real_path);

    fs::rename(&target_path, &real_path).with_context(|| {
        format!(
            "failed to move {} to {}",
            target_path.display(),
            real_path.display()
        )
    })?;

    let write_result = (|| -> Result<()> {
        fs::write(&target_path, wrapper.as_bytes())
            .with_context(|| format!("failed to write {}", target_path.display()))?;
        let mut permissions = fs::metadata(&target_path)?.permissions();
        permissions.set_mode(original_mode);
        fs::set_permissions(&target_path, permissions)
            .with_context(|| format!("failed to chmod {}", target_path.display()))?;
        Ok(())
    })();

    if let Err(err) = write_result {
        let _ = remove_file_ignore_not_found(&target_path);
        let _ = fs::rename(&real_path, &target_path);
        return Err(err);
    }

    println!(
        "installed proxy: {} -> {} (enabled when TRAFFIC_CONTROL_ENABLED=1)",
        target_path.display(),
        real_path.display()
    );
    Ok(0)
}

fn render_proxy_script(
    trafficcontrol_path: &Path,
    _original_path: &Path,
    real_path: &Path,
) -> String {
    let quoted_trafficcontrol = shell_quote(&path_to_string(trafficcontrol_path));
    let quoted_real = shell_quote(&path_to_string(real_path));
    format!(
        "#!/usr/bin/env bash\n\
{PROXY_MARKER}\n\
set -euo pipefail\n\
\n\
TRAFFICCONTROL={quoted_trafficcontrol}\n\
REAL_PROGRAM={quoted_real}\n\
\n\
if [[ \"${{{ACTIVE_ENV}:-}}\" == \"1\" ]]; then\n\
  exec \"$REAL_PROGRAM\" \"$@\"\n\
fi\n\
\n\
if [[ \"${{TRAFFIC_CONTROL_ENABLED:-}}\" == \"1\" ]]; then\n\
  exec \"$TRAFFICCONTROL\" -- \"$REAL_PROGRAM\" \"$@\"\n\
fi\n\
\n\
exec \"$REAL_PROGRAM\" \"$@\"\n"
    )
}

fn run() -> Result<i32> {
    let argv: Vec<OsString> = env::args_os().skip(1).collect();
    if matches!(argv.first(), Some(value) if value == OsStr::new("install-proxy")) {
        let args = parse_install_proxy_args(&argv[1..]);
        return install_proxy(&args.target);
    }

    let args = parse_run_args(&argv);
    validate_run_args(&args)?;

    if env::var(ACTIVE_ENV).ok().as_deref() == Some("1") {
        if args.verbose {
            eprintln!(
                "bypassing queue because {}=1; executing command directly",
                ACTIVE_ENV
            );
        }
        exec_command(&args.command)?;
    }

    let mut controller = TrafficControl::new(
        args.state_dir.clone(),
        args.slots,
        Duration::from_secs_f64(args.poll_interval),
        Some(Duration::from_secs_f64(args.timeout)),
        args.resource_env.clone(),
        args.verbose,
    )?;

    controller.enqueue(&args.command)?;
    let signals = install_signal_listener()?;

    let slot = match controller.wait_for_slot(signals.as_ref())? {
        Ok(slot) => slot,
        Err(Interrupted::Signal(signal)) => {
            let code = 128 + signal;
            controller.finalize(code)?;
            return Ok(code);
        }
    };

    controller.log(&format!(
        "dispatching slot={slot} job={} cmd={}",
        controller.job_id.as_deref().unwrap_or_default(),
        shell_join(&args.command)
    ));

    let return_code = match controller.run_command(&args.command, signals.as_ref())? {
        Ok(code) => code,
        Err(Interrupted::Signal(signal)) => {
            let code = 128 + signal;
            controller.finalize(code)?;
            return Ok(code);
        }
    };

    controller.finalize(return_code)?;
    Ok(return_code)
}

fn validate_run_args(args: &RunArgs) -> Result<()> {
    if args.slots < 1 {
        bail!("--slots must be >= 1");
    }
    if !(args.poll_interval.is_finite() && args.poll_interval > 0.0) {
        bail!("--poll-interval must be > 0");
    }
    if args.resource_env.is_empty() {
        bail!("--resource-env must be non-empty");
    }
    if !(args.timeout.is_finite() && args.timeout > 0.0) {
        bail!("--timeout must be > 0");
    }
    if args.command.is_empty() {
        bail!("missing command to execute");
    }
    Ok(())
}

fn exec_command(argv: &[OsString]) -> Result<()> {
    let program = argv.first().context("missing command to execute")?;
    let mut command = Command::new(program);
    if argv.len() > 1 {
        command.args(&argv[1..]);
    }
    let err = command.exec();
    Err(err).context("failed to exec child command")
}

fn install_signal_listener() -> Result<Arc<AtomicI32>> {
    let pending = Arc::new(AtomicI32::new(0));
    let mut signals = Signals::new([SIGINT, SIGTERM]).context("failed to register signals")?;
    let sink = Arc::clone(&pending);

    thread::spawn(move || {
        for signal in signals.forever() {
            if sink.load(Ordering::SeqCst) == 0 {
                sink.store(signal, Ordering::SeqCst);
            }
        }
    });

    Ok(pending)
}

fn pending_signal(signals: &AtomicI32) -> Option<i32> {
    match signals.load(Ordering::SeqCst) {
        0 => None,
        signal => Some(signal),
    }
}

fn env_f64_or_default(key: &str, default: f64) -> Result<f64> {
    match env::var(key) {
        Ok(value) => value
            .parse::<f64>()
            .with_context(|| format!("{key} must be a valid number")),
        Err(env::VarError::NotPresent) => Ok(default),
        Err(err) => Err(err).with_context(|| format!("failed to read {key}")),
    }
}

fn wait_status_message(resource_env: &str, ahead_count: usize) -> String {
    let noun = if ahead_count == 1 {
        "process"
    } else {
        "processes"
    };
    if resource_env == DEFAULT_RESOURCE_ENV {
        format!("Waiting for GPU, {ahead_count} {noun} ahead of you. Please be patient.")
    } else {
        format!(
            "Waiting for resource {resource_env}, {ahead_count} {noun} ahead of you. Please be patient."
        )
    }
}

fn hash_resource_key(resource_env: &str, resource_value: &str) -> String {
    let mut digest = Sha256::new();
    digest.update(resource_env.as_bytes());
    digest.update([0]);
    digest.update(resource_value.as_bytes());
    let hex = format!("{:x}", digest.finalize());
    hex[..16].to_owned()
}

fn argv_to_strings(argv: &[OsString]) -> Vec<String> {
    argv.iter()
        .map(|value| value.to_string_lossy().into_owned())
        .collect()
}

fn path_to_string(path: &Path) -> String {
    path.to_string_lossy().into_owned()
}

fn shell_join(argv: &[OsString]) -> String {
    argv.iter()
        .map(|value| shell_quote(&value.to_string_lossy()))
        .collect::<Vec<_>>()
        .join(" ")
}

fn shell_quote(value: &str) -> String {
    if value.is_empty() {
        return "''".to_owned();
    }
    if value.bytes().all(
        |byte| matches!(byte, b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'_' | b'/' | b'.' | b'-'),
    ) {
        return value.to_owned();
    }
    format!("'{}'", value.replace('\'', "'\"'\"'"))
}

fn write_atomic(path: &Path, contents: &[u8]) -> Result<()> {
    let tmp_path = temp_path_for(path);
    fs::write(&tmp_path, contents)
        .with_context(|| format!("failed to write {}", tmp_path.display()))?;
    fs::rename(&tmp_path, path).with_context(|| {
        format!(
            "failed to move {} into place at {}",
            tmp_path.display(),
            path.display()
        )
    })?;
    Ok(())
}

fn temp_path_for(path: &Path) -> PathBuf {
    let file_name = path
        .file_name()
        .map(|value| value.to_string_lossy().into_owned())
        .unwrap_or_else(|| "tmp".to_owned());
    path.with_file_name(format!("{file_name}.tmp"))
}

fn sorted_children(path: &Path) -> Result<Vec<PathBuf>> {
    let mut children = Vec::new();
    for entry in fs::read_dir(path).with_context(|| format!("failed to read {}", path.display()))? {
        let entry = entry?;
        children.push(entry.path());
    }
    children.sort();
    Ok(children)
}

fn remove_file_ignore_not_found(path: &Path) -> Result<()> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err).with_context(|| format!("failed to remove {}", path.display())),
    }
}

fn pid_alive(pid: i32) -> bool {
    let rc = unsafe { libc::kill(pid, 0) };
    if rc == 0 {
        return true;
    }
    match io::Error::last_os_error().raw_os_error() {
        Some(code) if code == libc::ESRCH => false,
        Some(code) if code == libc::EPERM => true,
        _ => true,
    }
}

fn hostname_string() -> Result<String> {
    let mut buffer = [0u8; 256];
    let rc = unsafe { libc::gethostname(buffer.as_mut_ptr() as *mut libc::c_char, buffer.len()) };
    if rc != 0 {
        return Err(io::Error::last_os_error()).context("failed to read hostname");
    }
    let len = buffer
        .iter()
        .position(|&byte| byte == 0)
        .unwrap_or(buffer.len());
    Ok(String::from_utf8_lossy(&buffer[..len]).into_owned())
}

fn now_secs() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs_f64()
}

fn expand_and_absolute(path: &Path) -> PathBuf {
    if let Some(stripped) = path.to_str().and_then(|value| value.strip_prefix("~/")) {
        if let Ok(home) = env::var("HOME") {
            return PathBuf::from(home).join(stripped);
        }
    }
    if path == Path::new("~") {
        if let Ok(home) = env::var("HOME") {
            return PathBuf::from(home);
        }
    }
    if path.is_absolute() {
        path.to_path_buf()
    } else {
        env::current_dir()
            .unwrap_or_else(|_| PathBuf::from("."))
            .join(path)
    }
}

fn exit_status_code(status: ExitStatus) -> i32 {
    if let Some(code) = status.code() {
        code
    } else if let Some(signal) = status.signal() {
        -signal
    } else {
        1
    }
}

fn main() {
    match run() {
        Ok(code) => process::exit(code),
        Err(err) => {
            eprintln!("trafficcontrol: {err:#}");
            process::exit(1);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, sync::atomic::AtomicI32};

    #[test]
    fn hash_resource_key_matches_python() {
        assert_eq!(
            hash_resource_key("CUDA_VISIBLE_DEVICES", "0"),
            "faaa8b8d649afe62"
        );
        assert_eq!(
            hash_resource_key("CUDA_VISIBLE_DEVICES", ""),
            "b25b3bd12916bc25"
        );
        assert_eq!(
            hash_resource_key("MY_RESOURCE", "alpha"),
            "bdc9f18741419426"
        );
    }

    #[test]
    fn wait_status_message_uses_expected_copy() {
        assert_eq!(
            wait_status_message("CUDA_VISIBLE_DEVICES", 1),
            "Waiting for GPU, 1 process ahead of you. Please be patient."
        );
        assert_eq!(
            wait_status_message("MY_RESOURCE", 2),
            "Waiting for resource MY_RESOURCE, 2 processes ahead of you. Please be patient."
        );
    }

    #[test]
    fn render_proxy_script_quotes_paths() {
        let script = render_proxy_script(
            Path::new("/tmp/space path/trafficcontrol"),
            Path::new("/tmp/space path/python"),
            Path::new("/tmp/space path/python.trafficcontrol-real"),
        );
        assert!(script.contains("TRAFFICCONTROL='/tmp/space path/trafficcontrol'"));
        assert!(script.contains("REAL_PROGRAM='/tmp/space path/python.trafficcontrol-real'"));
        assert!(script.contains("TRAFFIC_CONTROL_ENABLED"));
        assert!(script.contains(ACTIVE_ENV));
        assert!(script.contains("exec \"$REAL_PROGRAM\" \"$@\""));
        assert!(script.contains("exec \"$TRAFFICCONTROL\" -- \"$REAL_PROGRAM\" \"$@\""));
    }

    #[test]
    fn shell_quote_matches_basic_shell_expectations() {
        assert_eq!(shell_quote("/tmp/trafficcontrol"), "/tmp/trafficcontrol");
        assert_eq!(shell_quote("/tmp/space path"), "'/tmp/space path'");
        assert_eq!(shell_quote("it's"), "'it'\"'\"'s'");
    }

    #[test]
    fn empty_counter_file_is_treated_as_zero() {
        let test_root = env::temp_dir().join(format!(
            "trafficcontrol-test-{}-{}",
            process::id(),
            now_secs()
        ));

        let mut controller = TrafficControl::new(
            test_root.clone(),
            1,
            Duration::from_millis(10),
            Some(Duration::from_secs(1)),
            DEFAULT_RESOURCE_ENV.to_owned(),
            false,
        )
        .unwrap();
        controller.ensure_layout().unwrap();

        fs::create_dir_all(controller.counter_path.parent().unwrap()).unwrap();
        fs::write(&controller.counter_path, b"").unwrap();

        controller
            .enqueue(&[OsString::from("/bin/true")])
            .expect("empty counter should not fail enqueue");

        let result = controller.wait_for_slot(&AtomicI32::new(0)).unwrap();
        assert!(matches!(result, Ok(0)));

        let _ = fs::remove_dir_all(test_root);
    }
}
