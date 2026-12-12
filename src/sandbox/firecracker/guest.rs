use std::{
    collections::HashMap,
    fs::{self, File},
    io::{BufRead, BufReader, Read, Write},
    os::{
        fd::AsRawFd,
        unix::fs::{OpenOptionsExt, PermissionsExt},
    },
    path::Path,
    process::{Command, Stdio},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail};
use nix::{
    errno::Errno,
    libc,
    mount::{MntFlags, MsFlags, mount, umount, umount2},
    sys::{
        inotify::{AddWatchFlags, InitFlags, Inotify},
        reboot::{RebootMode, reboot},
        signal::{Signal, kill},
        socket::{AddressFamily, SockFlag, SockType, socket},
        time::TimeSpec,
        wait::{WaitStatus, waitpid},
    },
    time::{ClockId, clock_settime},
    unistd::{Gid, Pid, Uid, chown},
};
use serde_json::{Value, json};
use vsock::{VMADDR_CID_ANY, VsockListener, VsockStream};

const EXECUTOR_UID: u32 = 10001;
/// Where init and the host signal each other, out of the executor's reach.
const SIGNALS: &str = "/run/spare";
const READY: &str = "/run/spare/ready";
const RESUME: &str = "/run/spare/resume";
const SLOT_MOUNTED: &str = "/run/spare/slot-mounted";
/// A base the host asks the node to build, passed on with the next usage sample.
const BASE_REQUEST: &str = "/run/spare/base-request";
const MAX_BASE_REQUEST_BYTES: u64 = 64 << 10;
const CGROUPS: &str = "/sys/fs/cgroup";
const VM_CGROUP: &str = "/sys/fs/cgroup/vm";
const HOST_CGROUP: &str = "/sys/fs/cgroup/vm/host";
const ACTOR_CGROUP: &str = "/sys/fs/cgroup/vm/actor";
// Half the VM's 128 MiB over the actor's limit, which the kernel and the host process share.
const SQLITE_HEAP_LIMIT_MIB: &str = "64";
/// Size snapshots attach the drives in this order.
const SLOT_DISK: &str = "/dev/vdb";
const CODE_DISK: &str = "/dev/vdc";
const SCRATCH_DISK: &str = "/dev/vdd";
/// Where the code disk holds the project's image.
const IMAGE: &str = "/customer/.environment";
const ENVIRONMENT: &str = "/run/environment";
/// The executor's root: the VM's top-level directories until an assignment brings an image, whose
/// own then replace them.
const ACTOR_ROOT: &str = "/run/actor";
/// Bound from the VM into the actor's root and never replaced; the SDK lives in /node_modules.
const VM_FILESYSTEMS: [&str; 7] = [
    "/dev",
    "/proc",
    "/sys",
    "/tmp",
    "/customer",
    "/scratch",
    "/node_modules",
];
/// Left out of the actor's root.
const VM_ONLY: [&str; 2] = ["/run", "/slot"];
const HOST_CID: u32 = 2;
const INIT_PORT: u32 = 9000;
const LOG_PORT: u32 = 9001;
const MTU: i32 = 1460;
const BLKFLSBUF: libc::c_ulong = 0x1261;
const RNDADDENTROPY: libc::c_ulong = 0x4008_5203;
const RNDRESEEDCRNG: libc::c_ulong = 0x5207;
const MAX_LOG_LINE: u64 = 1 << 20;
const MAX_QUEUED_LOGS: usize = 8 << 20;
const LOG_BATCH_BYTES: usize = 64 << 10;
/// A restore holds a file open for each stretch of history it stages.
const OPEN_FILES: u64 = 65_536;

pub fn run() -> Result<()> {
    mount_filesystems()?;
    share_scratch()?;
    share("/customer")?;
    open_missing_stdio();
    nix::sys::resource::setrlimit(
        nix::sys::resource::Resource::RLIMIT_NOFILE,
        OPEN_FILES,
        OPEN_FILES,
    )
    .context("raise the open file limit")?;
    create_cgroups()?;
    let options = boot_options(&fs::read_to_string("/proc/cmdline")?);
    let dns = options.get("fc_dns").context("fc_dns missing")?;
    // The metadata server at times drops one of the two answers glibc asks for at once, and the
    // default waits five seconds before asking again.
    fs::write(
        "/tmp/resolv.conf",
        format!("nameserver {dns}\noptions single-request timeout:1 attempts:3\n"),
    )?;
    fs::create_dir_all("/tmp/home")?;
    give("/tmp/home", EXECUTOR_UID)?;
    fs::create_dir_all(SIGNALS)?;
    fs::set_permissions(SIGNALS, fs::Permissions::from_mode(0o700))?;
    furnish_actor_root()?;
    set_mtu("eth0", MTU)?;
    let (output, host) = start_host(&options)?;
    thread::spawn(move || reap(host));
    thread::spawn(move || forward_logs(output));
    while read_state().as_deref() != Some("parked") {
        thread::sleep(Duration::from_millis(5));
    }
    serve_sandboxd(host)
}

/// Without a console the kernel starts init with no standard streams; point them at /dev/null so
/// nothing writes into a descriptor that a later file or socket takes.
fn open_missing_stdio() {
    for fd in 0..3 {
        if unsafe { libc::fcntl(fd, libc::F_GETFD) } == -1
            && let Ok(null) = File::options().read(true).write(true).open("/dev/null")
        {
            let null = std::os::fd::IntoRawFd::into_raw_fd(null);
            if null != fd {
                unsafe { libc::dup2(null, fd) };
            }
        }
    }
}

fn mount_filesystems() -> Result<()> {
    for (source, target, kind, data) in [
        ("proc", "/proc", "proc", None),
        ("sysfs", "/sys", "sysfs", None),
        ("devtmpfs", "/dev", "devtmpfs", None),
        (
            "devpts",
            "/dev/pts",
            "devpts",
            Some("gid=5,mode=620,ptmxmode=666"),
        ),
        ("cgroup2", CGROUPS, "cgroup2", None),
        ("tmpfs", "/tmp", "tmpfs", Some("mode=1777")),
        ("tmpfs", "/customer", "tmpfs", Some("mode=0755")),
        ("tmpfs", "/run", "tmpfs", Some("mode=0755")),
    ] {
        fs::create_dir_all(target).with_context(|| format!("create {target}"))?;
        match mount(Some(source), target, Some(kind), MsFlags::empty(), data) {
            Ok(()) | Err(Errno::EBUSY) => {}
            Err(error) => return Err(error).with_context(|| format!("mount {target}")),
        }
    }
    Ok(())
}

fn create_cgroups() -> Result<()> {
    let enable_memory = |cgroup: &str| {
        fs::write(format!("{cgroup}/cgroup.subtree_control"), "+memory")
            .with_context(|| format!("enable the memory controller below {cgroup}"))
    };
    enable_memory(CGROUPS)?;
    for cgroup in [VM_CGROUP, HOST_CGROUP, ACTOR_CGROUP] {
        fs::create_dir(cgroup).with_context(|| format!("create {cgroup}"))?;
    }
    enable_memory(VM_CGROUP)?;
    fs::write(format!("{ACTOR_CGROUP}/memory.oom.group"), "1").context("group memory kills")?;
    fs::write(format!("{HOST_CGROUP}/cgroup.procs"), "0").context("join the host cgroup")
}

pub(crate) fn boot_options(cmdline: &str) -> HashMap<String, String> {
    cmdline
        .split_whitespace()
        .filter_map(|argument| argument.split_once('='))
        .map(|(key, value)| (key.to_owned(), value.to_owned()))
        .collect()
}

fn set_mtu(interface: &str, mtu: i32) -> Result<()> {
    let probe = socket(
        AddressFamily::Inet,
        SockType::Datagram,
        SockFlag::SOCK_CLOEXEC,
        None,
    )?;
    let mut request: libc::ifreq = unsafe { std::mem::zeroed() };
    for (slot, byte) in request.ifr_name.iter_mut().zip(interface.bytes()) {
        *slot = byte as libc::c_char;
    }
    request.ifr_ifru.ifru_mtu = mtu;
    Errno::result(unsafe { libc::ioctl(probe.as_raw_fd(), libc::SIOCSIFMTU as _, &request) })
        .with_context(|| format!("set the MTU of {interface}"))?;
    Ok(())
}

fn start_host(options: &HashMap<String, String>) -> Result<(impl Read + Send + 'static, Pid)> {
    let control_plane = options.get("fc_cp").context("fc_cp missing")?;
    let executor_uid = EXECUTOR_UID.to_string();
    let mut environment = vec![
        ("PATH", "/usr/local/bin:/usr/bin:/bin"),
        ("HOME", "/tmp/home"),
        ("DURABLE_ACTORS_PROCESS_ROLE", "spare"),
        ("DURABLE_ACTORS_CONTROL_PLANE_URL", control_plane.as_str()),
        ("DURABLE_ACTORS_SPARE_RESUME_FILE", RESUME),
        ("DURABLE_ACTORS_SPARE_READY_FILE", READY),
        ("DURABLE_ACTORS_GUEST_SLOT_MOUNTED", SLOT_MOUNTED),
        ("DURABLE_ACTORS_GUEST_BASE_REQUEST", BASE_REQUEST),
        ("DURABLE_ACTORS_EXECUTOR_SOCKET", "/tmp/executor.sock"),
        ("DURABLE_ACTORS_EXECUTOR_CGROUP", ACTOR_CGROUP),
        (
            "DURABLE_ACTORS_SQLITE_HEAP_LIMIT_MIB",
            SQLITE_HEAP_LIMIT_MIB,
        ),
        ("DURABLE_ACTORS_EXECUTOR_UID", executor_uid.as_str()),
        ("DURABLE_ACTORS_EXECUTOR_ROOT", ACTOR_ROOT),
        ("DURABLE_ACTORS_EXECUTOR_RUNTIME", "typescript"),
        ("DURABLE_ACTORS_BUN", "/usr/local/bin/bun"),
        (
            "DURABLE_ACTORS_SDK_HOST",
            "/node_modules/durable-actors/host.js",
        ),
        (
            "DURABLE_ACTORS_EXECUTOR_WARMUP",
            "/node_modules/durable-actors/warmup/actors.mjs",
        ),
        ("DURABLE_ACTORS_GUEST_SLOT", "/slot"),
        ("DURABLE_ACTORS_SQLITE_SLOT_DIR", "/slot/active"),
        ("DURABLE_ACTORS_NODE_CACHE_URL", "http://127.0.0.1:7103/"),
        ("RUST_LOG", "warn,durable_actors=info"),
    ];
    if let Some(endpoint) = options.get("fc_otlp") {
        environment.push(("OTEL_EXPORTER_OTLP_ENDPOINT", endpoint.as_str()));
    }
    if let Some(cache) = options.get("fc_code_cache") {
        environment.push(("DURABLE_ACTORS_CODE_CACHE_URL", cache.as_str()));
    }
    let (output, input) = std::io::pipe()?;
    let host = Command::new(std::env::current_exe()?)
        .env_clear()
        .envs(environment)
        .current_dir("/tmp/home")
        .stdin(Stdio::null())
        .stdout(input.try_clone()?)
        .stderr(input)
        .spawn()
        .context("start the host")?;
    Ok((output, Pid::from_raw(i32::try_from(host.id())?)))
}

fn reap(host: Pid) {
    loop {
        match waitpid(None::<Pid>, None) {
            Ok(WaitStatus::Exited(pid, code)) if pid == host => stop(code),
            Ok(WaitStatus::Signaled(pid, signal, _)) if pid == host => stop(-(signal as i32)),
            Ok(_) | Err(Errno::EINTR) => {}
            Err(_) => thread::sleep(Duration::from_secs(1)),
        }
    }
}

fn stop(code: i32) -> ! {
    let mut reason = exit_reason(code, oom_killed());
    nix::unistd::sync();
    if umount("/slot").is_ok() {
        reason.push_str(" unmounted");
    }
    // The serial console may be off in production, so the sandboxd also hears it over vsock.
    let line = format!("FC_EXIT {reason}\n");
    let _ = std::io::stdout().write_all(line.as_bytes());
    let _ = std::io::stdout().flush();
    if let Ok(mut node) = connect_node(LOG_PORT) {
        let _ = node.write_all(line.as_bytes());
    }
    let _ = reboot(RebootMode::RB_AUTOBOOT);
    std::process::exit(1)
}

pub(crate) fn exit_reason(code: i32, oom_killed: bool) -> String {
    match (oom_killed, code) {
        (true, _) => "out_of_memory".into(),
        (false, 0) => "idle".into(),
        (false, code) => format!("failed:{code}"),
    }
}

/// Counts the host process too: the kernel kills it, not the actor, when the VM runs out.
fn oom_killed() -> bool {
    crate::host::executor_cgroup::oom_kills(Path::new(VM_CGROUP)) > 0
}

/// Customer code writes these lines, so each and the queue are capped rather than growing guest
/// memory while sandboxd is slow to read.
fn forward_logs(output: impl Read + Send + 'static) {
    let queued = Arc::new(AtomicUsize::new(0));
    let (lines, pending) = mpsc::sync_channel::<Vec<u8>>(10_000);
    let counted = queued.clone();
    thread::spawn(move || {
        let mut output = BufReader::new(output);
        loop {
            let mut line = Vec::new();
            match (&mut output)
                .take(MAX_LOG_LINE)
                .read_until(b'\n', &mut line)
            {
                Ok(0) | Err(_) => return,
                Ok(_) => queue_line(&lines, &counted, line),
            }
        }
    });
    let mut connection: Option<VsockStream> = None;
    while let Ok(mut batch) = pending.recv() {
        while batch.len() < LOG_BATCH_BYTES
            && let Ok(line) = pending.try_recv()
        {
            batch.extend_from_slice(&line);
        }
        queued.fetch_sub(batch.len(), Ordering::Relaxed);
        loop {
            if connection.is_none() {
                connection = connect_node(LOG_PORT).ok();
            }
            match connection
                .as_mut()
                .map(|connection| connection.write_all(&batch))
            {
                Some(Ok(())) => break,
                _ => {
                    connection = None;
                    thread::sleep(Duration::from_millis(50));
                }
            }
        }
    }
}

fn queue_line(lines: &mpsc::SyncSender<Vec<u8>>, queued: &AtomicUsize, mut line: Vec<u8>) {
    if !line.ends_with(b"\n") {
        line.push(b'\n');
    }
    let len = line.len();
    if queued.fetch_add(len, Ordering::Relaxed) + len > MAX_QUEUED_LOGS
        || lines.try_send(line).is_err()
    {
        queued.fetch_sub(len, Ordering::Relaxed);
    }
}

/// One watch for init's lifetime: closing an inotify waits ~18 ms on a kernel grace period.
fn ready_file_changes() -> Result<&'static Inotify> {
    static CHANGES: std::sync::OnceLock<Inotify> = std::sync::OnceLock::new();
    if let Some(changes) = CHANGES.get() {
        return Ok(changes);
    }
    let changes = Inotify::init(InitFlags::IN_CLOEXEC)?;
    changes.add_watch(
        SIGNALS,
        AddWatchFlags::IN_MOVED_TO | AddWatchFlags::IN_CLOSE_WRITE,
    )?;
    Ok(CHANGES.get_or_init(|| changes))
}

fn connect_node(port: u32) -> Result<VsockStream> {
    Ok(VsockStream::connect_with_cid_port(HOST_CID, port)?)
}

fn serve_sandboxd(host: Pid) -> Result<()> {
    let listener = VsockListener::bind_with_cid_port(VMADDR_CID_ANY, INIT_PORT)?;
    loop {
        let (connection, _) = listener.accept()?;
        thread::spawn(move || serve(connection, host));
    }
}

fn serve(mut connection: VsockStream, host: Pid) {
    let mut line = String::new();
    let reply = match BufReader::new(&connection).read_line(&mut line) {
        Err(error) => Err(error.into()),
        Ok(_) => handle(&line, host),
    };
    let reply = match reply {
        Ok(mut reply) => {
            reply["ok"] = true.into();
            reply
        }
        Err(error) => json!({"ok": false, "error": format!("{error:#}")}),
    };
    if let Ok(mut bytes) = serde_json::to_vec(&reply) {
        bytes.push(b'\n');
        let _ = connection.write_all(&bytes);
    }
}

fn handle(line: &str, host: Pid) -> Result<Value> {
    let request: Value = serde_json::from_str(line)?;
    match request["op"].as_str() {
        Some("resume") => resume(&request, host),
        Some("started") => {
            let timeout = request["await_s"].as_f64().context("await_s missing")?;
            // The host writes its readiness, a JSON object, once its actor has started.
            await_state("started", |state| state.starts_with('{'), timeout)?;
            Ok(json!({}))
        }
        Some("clock") => {
            set_clock(&request)?;
            Ok(json!({}))
        }
        Some("usage") => usage(),
        Some("mount") => mount_deferred(host),
        Some("stop") => {
            kill(host, Signal::SIGTERM).context("stop the host")?;
            Ok(json!({}))
        }
        Some("status") => Ok(json!({"ready": read_state().as_deref() == Some("ready")})),
        op => bail!("unknown op {op:?}"),
    }
}

fn resume(request: &Value, host: Pid) -> Result<Value> {
    let started = Instant::now();
    // The host waits for these disks only once it has an actor, so the guest answers sooner.
    // sandboxd defers them when it may swap in a slot disk it restores the actor into.
    if request["defer_mount"].as_bool() != Some(true) {
        thread::spawn(move || {
            let _ = mount_or_kill(host);
        });
    }
    let entropy = set_clock_and_entropy(request)?;
    randomize_ports(&entropy)?;
    let clock_ms = elapsed_ms(started);
    limit_memory(request["memory_max_bytes"].as_u64())?;
    let limited_ms = elapsed_ms(started);
    let token = request["token"].as_str().context("token missing")?;
    if request["code"].as_bool() == Some(true) {
        mount_code()?;
        if Path::new(IMAGE).is_dir() {
            mount_environment()?;
        }
    }
    hand_to_host(RESUME, token.as_bytes())?;
    let handed_ms = elapsed_ms(started);
    let timeout = request["await_s"].as_f64().context("await_s missing")?;
    await_state("ready", |state| state == "ready", timeout)?;
    Ok(json!({
        "clock_ms": clock_ms,
        "limit_ms": limited_ms - clock_ms,
        "code_ms": handed_ms - limited_ms,
        "ready_ms": elapsed_ms(started) - handed_ms,
        "realtime_ns": now_ns()?,
    }))
}

fn mount_deferred(host: Pid) -> Result<Value> {
    if Path::new(SLOT_MOUNTED).exists() {
        return Ok(json!({}));
    }
    let started = Instant::now();
    mount_or_kill(host)?;
    Ok(json!({"mount_ms": elapsed_ms(started)}))
}

/// A host without its disks could never activate.
fn mount_or_kill(host: Pid) -> Result<()> {
    mount_disks().inspect_err(|_| {
        let _ = kill(host, Signal::SIGKILL);
    })
}

fn mount_disks() -> Result<()> {
    mount_slot()?;
    mount_scratch()?;
    fs::write(SLOT_MOUNTED, "")?;
    Ok(())
}

fn limit_memory(max_bytes: Option<u64>) -> Result<()> {
    let max_bytes = max_bytes.context("memory_max_bytes missing")?;
    fs::write(format!("{ACTOR_CGROUP}/memory.max"), max_bytes.to_string())
        .context("limit the actor's memory")
}

fn mount_code() -> Result<()> {
    flush(CODE_DISK)?;
    mount(
        Some(CODE_DISK),
        "/customer",
        Some("squashfs"),
        MsFlags::MS_RDONLY | MsFlags::MS_NODEV | MsFlags::MS_NOSUID,
        None::<&str>,
    )
    .context("mount /customer")
}

/// The scratch and code disks mount after the actor's root has bound their mount points, so
/// those propagate later mounts to its copies.
fn share_scratch() -> Result<()> {
    mount(
        Some("/scratch"),
        "/scratch",
        None::<&str>,
        MsFlags::MS_BIND,
        None::<&str>,
    )
    .context("bind /scratch")?;
    share("/scratch")
}

fn share(mount_point: &str) -> Result<()> {
    mount(
        None::<&str>,
        mount_point,
        None::<&str>,
        MsFlags::MS_SHARED,
        None::<&str>,
    )
    .with_context(|| format!("share {mount_point}"))
}

/// Built before the executor starts, so the snapshot holds it chrooted here; customer code runs as
/// a user that cannot leave a chroot.
fn furnish_actor_root() -> Result<()> {
    fs::create_dir_all(ACTOR_ROOT)?;
    for entry in fs::read_dir("/")? {
        let source = entry?.path();
        let path = source.to_string_lossy();
        if !VM_FILESYSTEMS.contains(&path.as_ref()) && !VM_ONLY.contains(&path.as_ref()) {
            place(&source, &actor_path(&source))?;
        }
    }
    for source in VM_FILESYSTEMS {
        let source = Path::new(source);
        let target = actor_path(source);
        fs::create_dir_all(&target)?;
        bind(source, &target)?;
    }
    Ok(())
}

/// Already-open files keep the VM's directories they came from, so the executor's loaded runtime
/// is unaffected.
fn replace_with_image(image: &Path) -> Result<()> {
    for entry in fs::read_dir(image)? {
        let entry = entry?;
        let path = Path::new("/").join(entry.file_name());
        if !VM_FILESYSTEMS.contains(&path.to_string_lossy().as_ref()) {
            let target = actor_path(&path);
            clear(&target)?;
            place(&entry.path(), &target)?;
        }
    }
    Ok(())
}

fn actor_path(path: &Path) -> std::path::PathBuf {
    Path::new(ACTOR_ROOT).join(path.strip_prefix("/").unwrap_or(path))
}

/// Directories are bound and symbolic links copied; a link resolves inside the actor's root.
fn place(source: &Path, target: &Path) -> Result<()> {
    let kind = fs::symlink_metadata(source)?.file_type();
    if kind.is_symlink() {
        std::os::unix::fs::symlink(fs::read_link(source)?, target)
            .with_context(|| format!("link {}", target.display()))?;
    } else if kind.is_dir() {
        fs::create_dir(target)?;
        bind(source, target)?;
    }
    Ok(())
}

fn clear(target: &Path) -> Result<()> {
    match fs::symlink_metadata(target) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
        Ok(found) if found.is_dir() => {
            match umount2(target, MntFlags::MNT_DETACH) {
                Ok(()) | Err(Errno::EINVAL) => {}
                Err(error) => {
                    return Err(error).with_context(|| format!("unmount {}", target.display()));
                }
            }
            Ok(fs::remove_dir(target)?)
        }
        Ok(_) => Ok(fs::remove_file(target)?),
    }
}

fn bind(source: &Path, target: &Path) -> Result<()> {
    mount(
        Some(source),
        target,
        None::<&str>,
        MsFlags::MS_BIND | MsFlags::MS_REC,
        None::<&str>,
    )
    .with_context(|| format!("bind {} into the actor's root", source.display()))
}

/// The image is read-only below an overlay in memory, where init writes the files the VM needs.
/// Image files belong to root, so the executor writes only where the VM's own filesystems are.
fn mount_environment() -> Result<()> {
    let [upper, work, root] = ["upper", "work", "root"].map(|name| format!("{ENVIRONMENT}/{name}"));
    for directory in [&upper, &work, &root] {
        fs::create_dir_all(directory)?;
    }
    let layers = format!("lowerdir={IMAGE},upperdir={upper},workdir={work}");
    mount(
        Some("overlay"),
        root.as_str(),
        Some("overlay"),
        MsFlags::MS_NOSUID,
        Some(layers.as_str()),
    )
    .context("mount the environment")?;
    write_environment_files(&root)?;
    replace_with_image(Path::new(&root))
}

fn write_environment_files(root: &str) -> Result<()> {
    let replace = |path: &str, contents: &[u8]| {
        let path = format!("{root}{path}");
        let _ = fs::remove_file(&path);
        fs::write(&path, contents).with_context(|| format!("write {path}"))
    };
    fs::create_dir_all(format!("{root}/etc"))?;
    replace("/etc/resolv.conf", &fs::read("/tmp/resolv.conf")?)?;
    replace(
        "/etc/hosts",
        b"127.0.0.1\tlocalhost\n::1\tlocalhost ip6-localhost ip6-loopback\n",
    )?;
    let passwd = fs::read_to_string(format!("{root}/etc/passwd")).unwrap_or_default();
    replace("/etc/passwd", passwd_with_executor(&passwd).as_bytes())
}

pub(crate) fn passwd_with_executor(passwd: &str) -> String {
    let entry = format!("executor:x:{EXECUTOR_UID}:{EXECUTOR_UID}::/tmp/home:/bin/sh\n");
    let uid = EXECUTOR_UID.to_string();
    let listed = passwd
        .lines()
        .any(|line| line.split(':').nth(2) == Some(uid.as_str()));
    match (listed, passwd.is_empty() || passwd.ends_with('\n')) {
        (true, _) => passwd.to_owned(),
        (false, true) => format!("{passwd}{entry}"),
        (false, false) => format!("{passwd}\n{entry}"),
    }
}

fn usage() -> Result<Value> {
    let read = |file: &str| fs::read_to_string(format!("{ACTOR_CGROUP}/{file}"));
    let current = read("memory.current").context("read the actor's memory")?;
    Ok(json!({
        "memory_bytes": working_set(current.trim().parse()?, &read("memory.stat")?),
        "memory_peak_bytes": read("memory.peak")?.trim().parse::<u64>()?,
        "base": take_base_request(),
    }))
}

fn take_base_request() -> Option<Value> {
    let file = File::open(BASE_REQUEST).ok()?;
    let _ = fs::remove_file(BASE_REQUEST);
    let mut bytes = Vec::new();
    file.take(MAX_BASE_REQUEST_BYTES)
        .read_to_end(&mut bytes)
        .ok()?;
    serde_json::from_slice(&bytes).ok()
}

/// Page cache the kernel can drop without the actor noticing does not count, as with kubelet.
pub(crate) fn working_set(current: u64, stat: &str) -> u64 {
    let inactive_file = stat
        .lines()
        .find_map(|line| line.strip_prefix("inactive_file "))
        .and_then(|bytes| bytes.trim().parse().ok())
        .unwrap_or(0);
    current.saturating_sub(inactive_file)
}

/// A restored guest's clock stopped at its snapshot, and its random pool is the snapshot's.
fn set_clock_and_entropy(request: &Value) -> Result<Vec<u8>> {
    set_clock(request)?;
    let entropy = decode_hex(request["entropy"].as_str().context("entropy missing")?)?;
    reseed(&entropy)?;
    Ok(entropy)
}

fn set_clock(request: &Value) -> Result<()> {
    let now = request["realtime_ns"]
        .as_u64()
        .context("realtime_ns missing")?;
    clock_settime(
        ClockId::CLOCK_REALTIME,
        TimeSpec::from_duration(Duration::from_nanos(now)),
    )?;
    Ok(())
}

/// Every VM restored from one size snapshot would pick its source ports from the same state, so a new
/// VM in a cell could reuse a connection's address that the cell's previous VM left behind.
fn randomize_ports(entropy: &[u8]) -> Result<()> {
    let seed = u16::from_le_bytes([entropy[0], entropy[1]]);
    let low = local_port_floor(seed);
    fs::write(
        "/proc/sys/net/ipv4/ip_local_port_range",
        format!("{low} {}", low + 16383),
    )
    .context("set the local port range")
}

pub(crate) fn local_port_floor(seed: u16) -> u32 {
    32768 + u32::from(seed) % 16384
}

fn now_ns() -> Result<u64> {
    Ok(std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_nanos() as u64)
}

fn elapsed_ms(since: Instant) -> f64 {
    since.elapsed().as_secs_f64() * 1000.0
}

fn reseed(entropy: &[u8]) -> Result<()> {
    let random = File::options().write(true).open("/dev/urandom")?;
    let length = i32::try_from(entropy.len())?;
    let mut pool = Vec::with_capacity(8 + entropy.len());
    pool.extend_from_slice(&(length * 8).to_ne_bytes());
    pool.extend_from_slice(&length.to_ne_bytes());
    pool.extend_from_slice(entropy);
    Errno::result(unsafe { libc::ioctl(random.as_raw_fd(), RNDADDENTROPY as _, pool.as_ptr()) })
        .context("add entropy")?;
    Errno::result(unsafe { libc::ioctl(random.as_raw_fd(), RNDRESEEDCRNG as _) })
        .context("reseed")?;
    Ok(())
}

pub(crate) fn decode_hex(hex: &str) -> Result<Vec<u8>> {
    if !hex.len().is_multiple_of(2) {
        bail!("odd-length hex");
    }
    (0..hex.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&hex[at..at + 2], 16).context("invalid hex"))
        .collect()
}

fn mount_slot() -> Result<()> {
    flush(SLOT_DISK)?;
    mount(
        Some(SLOT_DISK),
        "/slot",
        Some("ext4"),
        MsFlags::MS_NOATIME,
        None::<&str>,
    )
    .context("mount /slot")?;
    // An earlier VM's host may have left them unparked.
    for directory in ["/slot/active", "/slot/spool"] {
        let _ = fs::remove_dir_all(directory);
        fs::create_dir(directory)?;
    }
    fs::set_permissions("/slot", fs::Permissions::from_mode(0o700)).context("close /slot")
}

/// The executor may run what it writes here.
fn mount_scratch() -> Result<()> {
    flush(SCRATCH_DISK)?;
    mount(
        Some(SCRATCH_DISK),
        "/scratch",
        Some("ext4"),
        MsFlags::MS_NOATIME | MsFlags::MS_NODEV | MsFlags::MS_NOSUID,
        None::<&str>,
    )
    .context("mount /scratch")
}

fn flush(device: &str) -> Result<()> {
    let disk = File::open(device)?;
    Errno::result(unsafe { libc::ioctl(disk.as_raw_fd(), BLKFLSBUF as _) })
        .with_context(|| format!("flush {device}"))?;
    Ok(())
}

fn await_state(name: &str, reached: impl Fn(&str) -> bool, timeout_s: f64) -> Result<()> {
    let changes = ready_file_changes()?;
    let deadline = Instant::now() + Duration::from_secs_f64(timeout_s);
    loop {
        let state = read_state().unwrap_or_default();
        if reached(&state) {
            return Ok(());
        }
        if let Some(reason) = state.strip_prefix("failed: ") {
            bail!("the host failed: {reason}");
        }
        let Some(left) = deadline.checked_duration_since(Instant::now()) else {
            bail!("the host did not reach {name}");
        };
        let mut poll = libc::pollfd {
            fd: std::os::fd::AsRawFd::as_raw_fd(&std::os::fd::AsFd::as_fd(changes)),
            events: libc::POLLIN,
            revents: 0,
        };
        let wait = i32::try_from(left.as_millis() + 1).unwrap_or(i32::MAX);
        if unsafe { libc::poll(&mut poll, 1, wait) } > 0 {
            let _ = changes.read_events();
        }
    }
}

fn read_state() -> Option<String> {
    fs::read_to_string(READY)
        .ok()
        .map(|state| state.trim().to_owned())
}

/// Only the host may read what goes to it.
fn hand_to_host(path: &str, contents: &[u8]) -> Result<()> {
    let pending = format!("{path}.pending");
    File::options()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&pending)
        .with_context(|| format!("create {pending}"))?
        .write_all(contents)?;
    fs::rename(&pending, path).with_context(|| format!("place {path}"))
}

fn give(path: &str, uid: u32) -> Result<()> {
    chown(path, Some(Uid::from_raw(uid)), Some(Gid::from_raw(uid)))
        .with_context(|| format!("chown {path}"))
}

#[cfg(test)]
#[path = "../../../tests/unit/sandbox/firecracker/guest.rs"]
mod tests;
