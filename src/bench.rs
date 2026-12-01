//! Shared benchmark runner: CLI sweeps, workload execution, and resumable data directories.

pub mod backend;
pub mod data;
#[cfg(feature = "tier2")]
pub mod docker;
pub mod measure;
pub mod output;
pub mod perf_counters;
pub mod workload;

use std::path::{Path, PathBuf};

use clap::Args;

pub use crate::backend::{
    Backend, BackendCapabilities, BackendSession, DataModel, Durability, Key, KeyType, KeyWidth, RecordBatch, Result,
};

/// Version of the report layout, bumped when a field changes meaning.
const REPORT_SCHEMA_VERSION: u32 = 3;
/// Version of the adapters' observable behaviour, recorded in each report.
const ADAPTER_REVISION: u32 = 3;
/// Version of the data-directory identity, bumped when its inputs change.
const IDENTITY_VERSION: u32 = 4;
/// Version of the `.crudeval` manifest layout.
const MANIFEST_FORMAT: u32 = 1;

/// What happens to an embedded database between two timed runs.
#[derive(clap::ValueEnum, Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum BetweenRuns {
    Keep,
    Reopen,
    /// Reopen and drop the host page cache; Linux only.
    ReopenAndDropCaches,
}

/// How much of each read is checked.
#[derive(clap::ValueEnum, Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum Verify {
    /// Payload values and structure.
    Values,
    /// Structure only, to measure the cost of value checks separately.
    Structure,
}

/// Attempted entries per ordinary workload: a count, or a percentage of the initial records.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum EntryBudget {
    Count(u64),
    Percent(f64),
}

impl EntryBudget {
    /// Resolves the entry budget against the initial record count.
    pub fn entries(self, records: u64) -> u64 {
        match self {
            Self::Count(count) => count,
            Self::Percent(percent) => ((records as f64 * percent / 100.0).ceil() as u64).max(1),
        }
    }
}

impl fmt::Display for EntryBudget {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Count(count) => write!(formatter, "{count}"),
            Self::Percent(percent) => write!(formatter, "{percent}%"),
        }
    }
}

impl serde::Serialize for EntryBudget {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

#[derive(Args, Clone, Debug, serde::Serialize)]
pub struct CommonArgs {
    /// Initial record counts; comma-separated values form a sweep.
    #[arg(long, env = "CRUDEVAL_RECORDS", value_delimiter = ',', default_value = "100K", value_parser = |text: &str| parse_count_flag(text).map(|count| count as u64))]
    pub records: Vec<u64>,
    /// Worker counts, 0 for every core in the affinity mask; a sweep.
    #[arg(long, env = "CRUDEVAL_THREADS", value_delimiter = ',', default_value = "0", value_parser = parse_threads_flag)]
    pub threads: Vec<Threads>,
    /// Ordered comma-separated workload names.
    #[arg(long, env = "CRUDEVAL_WORKLOADS", value_delimiter = ',', default_value = workload::DEFAULT_WORKLOADS, value_parser = |text: &str| text.parse::<Workload>())]
    pub workloads: Vec<Workload>,
    /// Override key sampling for the selected workloads.
    #[arg(long, env = "CRUDEVAL_DISTRIBUTION", value_enum)]
    pub distribution: Option<data::Distribution>,
    /// Attempted entries per ordinary workload, as a count or percentage.
    #[arg(long, env = "CRUDEVAL_ENTRIES", default_value = "10%", value_parser = parse_entries_flag)]
    pub entries: EntryBudget,
    /// Time limit instead of an entry budget, like 30s or 500ms.
    #[arg(long, env = "CRUDEVAL_TIME_LIMIT", value_parser = parse_duration_flag)]
    #[serde(skip)]
    pub time_limit: Option<Duration>,
    /// Untimed run of each ordinary workload before its timed one, like 30s; 0s skips it.
    #[arg(long, env = "CRUDEVAL_WARMUP", default_value = "30s", value_parser = |text: &str| match text { "0s" => Ok(Duration::ZERO), _ => parse_duration_flag(text) })]
    #[serde(skip)]
    pub warmup: Duration,
    /// Binary payload size or range, such as 1KB or 100..1KB.
    #[arg(long, env = "CRUDEVAL_VALUE_SIZE", default_value = "1KB", value_parser = workload::parse_value_size)]
    #[serde(serialize_with = "serialize_value_size")]
    pub value_size: RangeInclusive<Bytes>,
    /// Parent directories for isolated, marked benchmark databases, one per drive; the first holds the marker.
    #[arg(long, env = "CRUDEVAL_DATA_DIR", value_delimiter = ',', default_value = "data")]
    pub data_dir: Vec<PathBuf>,
    /// Directory for JSON reports.
    #[arg(long, env = "CRUDEVAL_OUTPUT", default_value = "results")]
    pub output: PathBuf,
    /// Seed of data and per-worker random generators, or `random` to draw one.
    #[arg(long, env = "CRUDEVAL_SEED", default_value = "42", value_parser = parse_seed_flag)]
    pub seed: Seed,
    /// Requested write durability; adapters report their effective settings.
    #[arg(long, env = "CRUDEVAL_DURABILITY", value_enum, default_value = "none")]
    pub durability: Durability,
    /// Memory the engine may use, page cache included; at most this process's cgroup limit, which is the default.
    #[arg(long, env = "CRUDEVAL_MEMORY_LIMIT", value_parser = |text: &str| workload::parse_size(text).map(|bytes| bytes.0))]
    pub memory_limit: Option<u64>,
    /// Storage model to exercise.
    #[arg(long, env = "CRUDEVAL_DATA_MODEL", value_enum, default_value = "key-value")]
    pub data_model: DataModel,
    /// Keys records get from their ordinals: u32, u64, uuid-v4 or uuid-v7.
    #[arg(long, env = "CRUDEVAL_KEY_TYPE", value_enum, default_value = "uuid-v7")]
    pub key_type: KeyType,
    /// Ascending, unique keys that ordinals index into: `.i32bin`, `.u64bin` or `.uuidbin` shards.
    #[arg(long, env = "CRUDEVAL_KEYS", value_name = "PATH|GLOB", conflicts_with = "key_type")]
    pub keys: Option<PathBuf>,
    /// Outgoing graph degree, capped at the initial population minus one.
    #[arg(long, env = "CRUDEVAL_DEGREE", default_value = "8", value_parser = parse_count_flag)]
    pub degree: usize,
    /// Calls per transaction; unset leaves transaction boundaries to the adapter.
    #[arg(long, env = "CRUDEVAL_CALLS_PER_TRANSACTION", value_parser = parse_count_flag)]
    pub calls_per_transaction: Option<usize>,
    /// Aggregate scheduled calls per second across workers.
    #[arg(long, env = "CRUDEVAL_CALLS_PER_SECOND", value_parser = parse_rate_flag)]
    pub calls_per_second: Option<f64>,
    /// Check payload values and structure, or structure only.
    #[arg(long, env = "CRUDEVAL_VERIFY", value_enum, default_value = "values")]
    pub verify: Verify,
    /// Record worker hardware counters per phase; requires Linux and the perf-counters feature.
    #[arg(long, env = "CRUDEVAL_PERF_COUNTERS", default_value_t = false, value_parser = clap::builder::BoolishValueParser::new())]
    pub perf_counters: bool,
    /// Keep an embedded database open between runs, reopen it, or also drop the page cache.
    #[arg(long, env = "CRUDEVAL_BETWEEN_RUNS", value_enum, default_value = "keep")]
    pub between_runs: BetweenRuns,
}

impl CommonArgs {
    /// How wide engines store this run's keys: the key file's width, or the key type's.
    pub fn key_width(&self) -> Result<KeyWidth> {
        match &self.keys {
            Some(path) => KeyWidth::of_file(path),
            None => Ok(self.key_type.width()),
        }
    }
    /// The configuration directory at `path` mirrored under every `--data-dir` after the first.
    pub fn further_data_dirs(&self, path: &Path) -> Vec<PathBuf> {
        let name = path.file_name().unwrap_or_default();
        self.data_dir[1..].iter().map(|parent| parent.join(name)).collect()
    }
}

/// Runs every configuration; `backend_settings` are echoed after the common settings as "- Name: value".
pub fn run(
    args: CommonArgs,
    backend_options: impl serde::Serialize,
    backend_settings: &[(&str, String)],
    open: impl Fn(&CommonArgs, &Path) -> Result<Box<dyn Backend, System>>,
) -> Result<()> {
    run_benchmarks(
        args,
        serde_json::to_value(backend_options).map_err(|e| e.to_string())?,
        backend_settings,
        open,
    )
}

use std::{
    alloc::System,
    fmt,
    hash::{BuildHasher, Hasher, RandomState},
    num::{NonZeroU16, NonZeroUsize},
    ops::{Range, RangeInclusive},
    sync::{
        atomic::{AtomicBool, Ordering},
        Barrier, OnceLock,
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use crate::{
    backend::CONFLICT,
    data::{derive_seed, KeySpace, RandomGenerator},
    measure::{ResourceSampler, WorkloadMeasurements},
    workload::{Operation, Workload},
};

pub mod model;

/// Parses the command line; a bad value prints `--name="value" does not parse, expected ...` and exits with 1.
pub fn parse_cli<T: clap::Parser>() -> T {
    use clap::error::{ContextKind, ContextValue, ErrorKind};

    let error = match T::try_parse() {
        Ok(cli) => return cli,
        Err(error) if !error.use_stderr() => error.exit(),
        Err(error) => error,
    };
    let context = |kind| match error.get(kind) {
        Some(ContextValue::String(text)) => text.as_str(),
        _ => "",
    };
    let expected = match (
        error.kind(),
        std::error::Error::source(&error),
        error.get(ContextKind::ValidValue),
    ) {
        (ErrorKind::ValueValidation, Some(expected), _) => expected.to_string(),
        (ErrorKind::InvalidValue, _, Some(ContextValue::Strings(values))) if !values.is_empty() => {
            format!("expected one of {}", values.join(", "))
        }
        (ErrorKind::InvalidValue, _, _) => "expected a non-empty value".into(),
        _ => {
            eprint!("{error}");
            std::process::exit(1)
        }
    };
    let flag = context(ContextKind::InvalidArg).split(' ').next().unwrap_or_default();
    eprintln!(
        "{flag}=\"{}\" does not parse, {expected}",
        context(ContextKind::InvalidValue)
    );
    std::process::exit(1)
}

/// Parses a 32-bit unsigned integer, or `random` as 32 bits from the OS entropy source.
pub fn parse_seed(text: &str) -> Option<Seed> {
    if text == "random" {
        return Some(Seed(RandomState::new().build_hasher().finish() as u32));
    }
    let digits = !text.is_empty() && text.bytes().all(|byte| byte.is_ascii_digit());
    digits.then(|| text.parse().ok().map(Seed)).flatten()
}

/// Parses a thread count like `8`, or `0` as `all_cores`.
pub fn parse_threads(text: &str, all_cores: NonZeroUsize) -> Option<Threads> {
    match text {
        "0" => Some(Threads(all_cores)),
        _ => parse_count(text).and_then(NonZeroUsize::new).map(Threads),
    }
}

/// Parses a count like `10000` or `10M`: `K`, `M`, `G`, `T` are powers of 1000 in any case, and zero is `None`.
pub fn parse_count(text: &str) -> Option<usize> {
    let split = text.find(|c: char| !c.is_ascii_digit()).unwrap_or(text.len());
    let exponent = ["", "k", "m", "g", "t"]
        .iter()
        .position(|unit| text[split..].eq_ignore_ascii_case(unit))?;
    let count = text[..split]
        .parse::<usize>()
        .ok()?
        .checked_mul(1000usize.pow(exponent as u32))?;
    (count != 0).then_some(count)
}

fn parse_digits(text: &str) -> Option<u64> {
    let digits = !text.is_empty() && text.bytes().all(|byte| byte.is_ascii_digit());
    digits.then(|| text.parse().ok()).flatten().filter(|&count| count != 0)
}

/// Parses a duration like `200ms` or `10s`; a bare number, a fraction or zero is `None`.
pub fn parse_duration(text: &str) -> Option<Duration> {
    match text.strip_suffix("ms") {
        Some(count) => parse_digits(count).map(Duration::from_millis),
        None => parse_digits(text.strip_suffix('s')?).map(Duration::from_secs),
    }
}

/// Spells a duration the way `parse_duration` reads it: `1s`, `1500ms`.
pub fn spell_duration(duration: Duration) -> String {
    let milliseconds = duration.as_millis();
    match milliseconds % 1000 {
        0 => format!("{}s", milliseconds / 1000),
        _ => format!("{milliseconds}ms"),
    }
}

/// Spells a size the way `parse_size` reads it: `256MB`, `1000`.
pub fn spell_size(bytes: u64) -> String {
    let (mut count, mut unit) = (bytes, "");
    for larger in ["KB", "MB", "GB", "TB"] {
        if count == 0 || count % 1024 != 0 {
            break;
        }
        count /= 1024;
        unit = larger;
    }
    format!("{count}{unit}")
}

/// A 32-bit run seed, an integer or drawn from the OS for `random`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
pub struct Seed(pub u32);

impl From<Seed> for u64 {
    fn from(seed: Seed) -> u64 {
        u64::from(seed.0)
    }
}

impl fmt::Display for Seed {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}", self.0)
    }
}

/// A thread count; `0` in the variable resolves to every core when read, so it is never zero.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
pub struct Threads(pub NonZeroUsize);

impl Threads {
    pub const ONE: Threads = Threads(NonZeroUsize::MIN);
}

impl fmt::Display for Threads {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}", self.0)
    }
}

/// A size in bytes, never an element count; prints the way `parse_size` reads it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, serde::Serialize)]
pub struct Bytes(pub u64);

impl fmt::Display for Bytes {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&spell_size(self.0))
    }
}

/// A TCP port; `0` is rejected at parse time.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
pub struct Port(pub NonZeroU16);

impl From<Port> for u16 {
    fn from(port: Port) -> u16 {
        port.0.get()
    }
}

impl fmt::Display for Port {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}", self.0)
    }
}

/// Parses a TCP port from 1 to 65535.
pub fn parse_port(text: &str) -> Result<Port> {
    parse_count(text)
        .and_then(|port| u16::try_from(port).ok())
        .and_then(NonZeroU16::new)
        .map(Port)
        .ok_or_else(|| "expected a port from 1 to 65535".into())
}

/// `parse_count` for clap.
pub fn parse_count_flag(text: &str) -> Result<usize> {
    parse_count(text).ok_or_else(|| "expected a positive count like 1000 or 10M".into())
}

/// `parse_threads` for clap, with `0` resolved to every available core.
pub fn parse_threads_flag(text: &str) -> Result<Threads> {
    let all_cores = std::thread::available_parallelism().unwrap_or(NonZeroUsize::MIN);
    parse_threads(text, all_cores).ok_or_else(|| "expected a count, 0 for all cores".into())
}

/// `parse_seed` for clap.
pub fn parse_seed_flag(text: &str) -> Result<Seed> {
    parse_seed(text).ok_or_else(|| "expected an unsigned integer or random".into())
}

/// `parse_duration` for clap.
pub fn parse_duration_flag(text: &str) -> Result<Duration> {
    parse_duration(text).ok_or_else(|| "expected a duration like 200ms or 10s".into())
}

/// Parses an unsigned decimal like `1000` or `2.5`; signs, exponents and non-finite spellings are `None`.
fn parse_decimal(text: &str) -> Option<f64> {
    let digits = text.starts_with(|c: char| c.is_ascii_digit())
        && text.bytes().all(|byte| byte.is_ascii_digit() || byte == b'.');
    digits.then(|| text.parse().ok()).flatten()
}

fn parse_rate_flag(text: &str) -> Result<f64> {
    parse_decimal(text)
        .filter(|rate| *rate > 0.0)
        .ok_or_else(|| "expected a positive rate like 1000 or 2.5".into())
}

fn parse_entries_flag(text: &str) -> Result<EntryBudget> {
    let budget = match text.strip_suffix('%') {
        Some(percent) => parse_decimal(percent)
            .filter(|percent| *percent > 0.0 && *percent <= 100.0)
            .map(EntryBudget::Percent),
        None => parse_count(text).map(|count| EntryBudget::Count(count as u64)),
    };
    budget.ok_or_else(|| "expected a positive count like 10K or a percentage like 10%".into())
}

/// Spells a payload size or range the way `--value-size` reads it.
fn spell_value_size(sizes: &RangeInclusive<Bytes>) -> String {
    match sizes.start() == sizes.end() {
        true => sizes.start().to_string(),
        false => format!("{}..{}", sizes.start(), sizes.end()),
    }
}

fn serialize_value_size<S: serde::Serializer>(
    sizes: &RangeInclusive<Bytes>,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
    serializer.collect_str(&spell_value_size(sizes))
}

/// Spells a `clap::ValueEnum` value the way the command line takes it.
pub fn spell_value<T: clap::ValueEnum>(value: &T) -> String {
    value
        .to_possible_value()
        .map_or_else(String::new, |value| value.get_name().to_owned())
}

/// Joins values with commas, the way list flags read them.
fn spell_list<T: fmt::Display>(values: &[T]) -> String {
    values.iter().map(T::to_string).collect::<Vec<_>>().join(",")
}

fn drop_page_cache() -> Result<()> {
    #[cfg(target_os = "linux")]
    {
        unsafe {
            libc::sync();
        }
        std::fs::write("/proc/sys/vm/drop_caches", b"3\n").map_err(|e| format!("drop page cache: {e}"))
    }
    #[cfg(not(target_os = "linux"))]
    {
        Err("--between-runs reopen-and-drop-caches requires Linux".into())
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
struct DataManifest {
    format: u32,
    identity: String,
    floor: u64,
    next: u64,
    #[serde(default)]
    aborted: Vec<Range<u64>>,
    #[serde(default)]
    survivors: Vec<Range<u64>>,
    dirty: bool,
}

impl DataManifest {
    fn read(path: &Path, identity: &str) -> Result<Self> {
        let bytes = std::fs::read(path.join(".crudeval"))
            .map_err(|e| format!("unowned benchmark directory {}: {e}", path.display()))?;
        let manifest: Self = serde_json::from_slice(&bytes)
            .map_err(|e| format!("invalid benchmark manifest {}: {e}", path.display()))?;
        if manifest.format != MANIFEST_FORMAT || manifest.identity != identity || manifest.floor > manifest.next {
            return Err(format!("benchmark manifest configuration mismatch: {}", path.display()));
        }
        Ok(manifest)
    }
    fn write(&self, path: &Path) -> Result<()> {
        let temporary = path.join(".crudeval.tmp");
        let file = std::fs::File::create(&temporary).map_err(|e| e.to_string())?;
        serde_json::to_writer(&file, self).map_err(|e| e.to_string())?;
        file.sync_all().map_err(|e| e.to_string())?;
        std::fs::rename(temporary, path.join(".crudeval")).map_err(|e| e.to_string())
    }
}

fn run_benchmarks(
    args: CommonArgs,
    backend_options: serde_json::Value,
    backend_settings: &[(&str, String)],
    open: impl Fn(&CommonArgs, &Path) -> Result<Box<dyn Backend, System>>,
) -> Result<()> {
    if args.perf_counters && !cfg!(all(target_os = "linux", feature = "perf-counters")) {
        return Err("--perf-counters requires Linux and the perf-counters feature".into());
    }
    let to_usize = |bytes: Bytes| usize::try_from(bytes.0).map_err(|_| "--value-size exceeds platform limit");
    let sizes = to_usize(*args.value_size.start())?..=to_usize(*args.value_size.end())?;
    let mut workloads = args.workloads.clone();
    if let Some(distribution) = args.distribution {
        for workload in &mut workloads {
            if workload.name == "read-latest-95-insert-5" && distribution != data::Distribution::Latest {
                return Err(
                    "read-latest-95-insert-5 requires --distribution latest or no distribution override".into(),
                );
            }
            workload.distribution = distribution;
        }
    }
    if workloads.iter().any(|workload| {
        workload.operations.iter().any(|(op, _)| *op == Operation::Delete)
            && workload
                .operations
                .iter()
                .any(|(op, _)| matches!(op, Operation::Insert | Operation::Update | Operation::ReadModifyWrite))
    }) {
        return Err("delete workloads cannot mix insertion or updates".into());
    }
    let loading = workloads[0].operations[0].0.loads();
    if workloads.iter().skip(1).any(|w| w.operations[0].0.loads()) {
        return Err("bulk-load must be the first workload".into());
    }
    if args.between_runs == BetweenRuns::ReopenAndDropCaches && !cfg!(target_os = "linux") {
        return Err("--between-runs reopen-and-drop-caches requires Linux".into());
    }
    let unset = || "none".to_owned();
    eprintln!("- Records: {}", spell_list(&args.records));
    eprintln!("- Threads: {}", spell_list(&args.threads));
    eprintln!("- Workloads: {}", spell_list(&args.workloads));
    eprintln!(
        "- Distribution: {}",
        args.distribution.as_ref().map_or_else(unset, spell_value)
    );
    match args.time_limit {
        Some(time_limit) => eprintln!("- Time limit: {}", spell_duration(time_limit)),
        None => eprintln!("- Entries: {}", args.entries),
    }
    eprintln!("- Warmup: {}", spell_duration(args.warmup));
    eprintln!("- Value size: {}", spell_value_size(&args.value_size));
    let data_dirs: Vec<_> = args.data_dir.iter().map(|dir| dir.display().to_string()).collect();
    eprintln!("- Data dir: {}", data_dirs.join(","));
    eprintln!("- Output: {}", args.output.display());
    eprintln!("- Seed: {}", args.seed);
    eprintln!("- Durability: {}", spell_value(&args.durability));
    eprintln!("- Data model: {}", spell_value(&args.data_model));
    eprintln!("- Degree: {}", args.degree);
    eprintln!(
        "- Calls per transaction: {}",
        args.calls_per_transaction.map_or_else(unset, |calls| calls.to_string())
    );
    eprintln!(
        "- Calls per second: {}",
        args.calls_per_second.map_or_else(unset, |calls| calls.to_string())
    );
    eprintln!("- Verify: {}", spell_value(&args.verify));
    eprintln!("- Perf counters: {}", args.perf_counters);
    eprintln!("- Between runs: {}", spell_value(&args.between_runs));
    let budget = output::Budget::resolve(args.memory_limit)?.install();
    eprintln!("- Cores: {} ({})", budget.cores, budget.cpus);
    eprintln!("- Memory limit: {}", Bytes(budget.memory_limit));
    for (name, value) in backend_settings {
        eprintln!("- {name}: {value}");
    }
    let keys = data::Keys::new(args.keys.as_deref(), args.key_type)?;
    let executable = std::env::current_exe().map_err(|e| e.to_string())?;
    let engine = executable.file_stem().and_then(|s| s.to_str()).unwrap_or("crudeval");
    for &records in &args.records {
        for &threads in &args.threads {
            let budget = args.entries.entries(records);
            let mut config = args.clone();
            config.records = vec![records];
            config.threads = vec![threads];
            let identity = output::config_hash(&(
                IDENTITY_VERSION,
                records,
                threads.0.get(),
                args.data_model,
                args.key_type,
                args.keys.as_deref(),
                keys.capacity(),
                args.durability,
                args.seed,
                (*sizes.start(), *sizes.end()),
                args.degree,
                args.data_dir.len(),
                &backend_options,
            ))?;
            let path = args.data_dir[0].join(format!("{engine}-{identity}"));
            let further = args.further_data_dirs(&path);
            let previous = if path.exists() {
                Some(DataManifest::read(&path, &identity)?)
            } else {
                None
            };
            let mut manifest = if loading {
                // Only the marker in the first directory vouches for the others.
                for dir in std::iter::once(&path).chain(&further) {
                    match (dir.exists(), previous.is_some()) {
                        (true, true) => std::fs::remove_dir_all(dir).map_err(|e| e.to_string())?,
                        (true, false) => return Err(format!("unowned benchmark directory {}", dir.display())),
                        _ => {}
                    }
                    std::fs::create_dir_all(dir).map_err(|e| e.to_string())?;
                }
                let manifest = DataManifest {
                    format: MANIFEST_FORMAT,
                    identity,
                    floor: 0,
                    next: 0,
                    aborted: Vec::new(),
                    survivors: Vec::new(),
                    dirty: true,
                };
                manifest.write(&path)?;
                manifest
            } else {
                let manifest = previous.ok_or("no existing benchmark data; start with bulk-load")?;
                if manifest.dirty {
                    return Err("previous mutation was interrupted or failed; restart with bulk-load".into());
                }
                manifest
            };
            let mut backend = open(&config, &path)?;
            if args.calls_per_transaction.is_some() && !backend.capabilities().transactions {
                return Err("this backend does not support --calls-per-transaction".into());
            }
            if !further.is_empty() && !backend.capabilities().multiple_data_dirs {
                return Err("this backend keeps its files in one --data-dir".into());
            }
            let mut report = output::ConfigReport {
                schema_version: REPORT_SCHEMA_VERSION,
                started_unix_seconds: SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs(),
                machine: output::collect_machine_info(),
                workload: config.clone(),
                config: backend.metadata(),
                capabilities: backend.capabilities(),
                phases: Vec::new(),
            };
            report
                .config
                .insert("key_bytes".into(), config.key_width()?.size().into());
            report.config.insert("adapter_revision".into(), ADAPTER_REVISION.into());
            if let Some(time_limit) = args.time_limit {
                report
                    .config
                    .insert("time_limit".into(), spell_duration(time_limit).into());
            }
            report
                .config
                .insert("warmup".into(), spell_duration(args.warmup).into());
            report.config.insert(
                "latency_scope".into(),
                "attempted calls, including failures and rolled-back transactions".into(),
            );
            report.config.insert(
                "throughput_scope".into(),
                "successful entries published after commit".into(),
            );
            report.config.insert("backend_options".into(), backend_options.clone());
            report.config.insert(
                "data_disks".into(),
                output::data_disks(&report.machine, std::iter::once(&path).chain(&further)),
            );
            report.config.insert("initial_key_floor".into(), manifest.floor.into());
            report.config.insert("initial_key_end".into(), manifest.next.into());
            if args.perf_counters {
                report.config.insert(
                    "hardware_counters_scope".into(),
                    "benchmark worker threads; excludes engine background threads and servers".into(),
                );
            }
            let keyspace = KeySpace::restore(manifest.floor..manifest.next, &manifest.aborted, &manifest.survivors)?;
            let model = model::RecordGenerator::new(
                args.data_model,
                &keys,
                args.seed.into(),
                sizes.clone(),
                records,
                args.degree,
            )?;
            eprintln!(
                "{} · {records} records · {threads} threads · {:?}",
                engine, args.data_model
            );
            eprintln!(
                "{:<36} {:>13} {:>12} {:>10} {:>10}",
                "workload", "entries/s", "p99 (µs)", "missing", "aborted"
            );
            for (index, workload) in workloads.iter().enumerate() {
                let mut reopen_flush_seconds = 0.0;
                if index > 0 && args.between_runs != BetweenRuns::Keep {
                    let flush_start = Instant::now();
                    backend.flush()?;
                    reopen_flush_seconds = flush_start.elapsed().as_secs_f64();
                    drop(backend);
                    if args.between_runs == BetweenRuns::ReopenAndDropCaches {
                        drop_page_cache()?;
                    }
                    backend = open(&config, &path)?;
                }
                let needs_range = workload
                    .operations
                    .iter()
                    .any(|(op, _)| matches!(op, Operation::RangeRead | Operation::FullScan));
                // A full scan splits ordinals among workers and walks each slice in key order, which
                // random UUIDs do not follow.
                let scans_ordinals = workload.operations.iter().any(|(op, _)| *op == Operation::FullScan)
                    && config.key_type == KeyType::UuidV4
                    && config.keys.is_none();
                let skipped = needs_range && !backend.capabilities().ordered_ranges || scans_ordinals;
                let mutating = !skipped
                    && workload.operations.iter().any(|(operation, _)| {
                        matches!(
                            operation,
                            Operation::Insert
                                | Operation::Update
                                | Operation::Delete
                                | Operation::ReadModifyWrite
                                | Operation::BulkLoad
                                | Operation::Ingest
                        )
                    });
                if mutating {
                    manifest.dirty = true;
                    manifest.write(&path)?;
                }
                let operation = workload.operations[0].0;
                let warms_up = !args.warmup.is_zero() && !operation.loads() && operation != Operation::FullScan;
                let warmup = match warms_up && !skipped {
                    true => Some(execute_phase(
                        backend.as_ref(),
                        &config,
                        workload,
                        &keyspace,
                        &model,
                        budget,
                        Some(args.warmup),
                    )?),
                    false => None,
                };
                let mut phase = match warmup {
                    _ if skipped => empty_phase(workload, "skipped", Some("ordered ranges unsupported".into())),
                    Some(warmup) if warmup.status == "failed" => warmup,
                    _ => execute_phase(
                        backend.as_ref(),
                        &config,
                        workload,
                        &keyspace,
                        &model,
                        budget,
                        args.time_limit,
                    )?,
                };
                phase.reopen_flush_seconds = reopen_flush_seconds;
                let flush_start = Instant::now();
                if phase.status != "skipped" {
                    if let Err(error) = backend.flush() {
                        phase.error = Some(error);
                        phase.status = "failed".into();
                        phase.failed += 1;
                    }
                    phase.flush_seconds = flush_start.elapsed().as_secs_f64();
                    if operation.loads() {
                        phase.throughput =
                            phase.entries as f64 / (phase.elapsed_seconds + phase.flush_seconds).max(f64::MIN_POSITIVE);
                    }
                }
                if mutating && phase.status == "completed" {
                    let live = keyspace.live();
                    manifest.floor = live.start;
                    manifest.next = live.end;
                    keyspace.aborted(&mut manifest.aborted);
                    keyspace.survivors(&mut manifest.survivors);
                    manifest.dirty = false;
                    manifest.write(&path)?;
                }
                phase.disk_bytes = backend.disk_bytes()?;
                phase.server_usage = backend.server_usage()?;
                let p99 = phase.latency.values().map(|l| l.p99_ns).max().unwrap_or(0) as f64 / 1000.0;
                let aborted =
                    100.0 * phase.aborted as f64 / (phase.entries + phase.missing + phase.aborted).max(1) as f64;
                eprintln!(
                    "{:<36} {:>13.0} {:>12.1} {:>10} {:>9.1}% {}",
                    workload.name, phase.throughput, p99, phase.missing, aborted, phase.status
                );
                let error = if phase.status == "failed" {
                    phase.error.clone()
                } else {
                    None
                };
                report.phases.push(phase);
                let report_path = output::write_report(&args.output, &report)?;
                if let Some(error) = error {
                    return Err(format!("{error}; report: {}", report_path.display()));
                }
            }
        }
    }
    Ok(())
}

fn empty_phase(workload: &Workload, status: &str, error: Option<String>) -> output::WorkloadReport {
    output::WorkloadReport {
        workload: workload.name.clone(),
        status: status.into(),
        elapsed_seconds: 0.0,
        flush_seconds: 0.0,
        reopen_flush_seconds: 0.0,
        calls: 0,
        entries: 0,
        throughput: 0.0,
        missing: 0,
        failed: 0,
        aborted: 0,
        corrupted: 0,
        processed_bytes: 0,
        latency: Default::default(),
        timeline_entries: Vec::new_in(System),
        timeline_buffer_growths: 0,
        client_usage: Default::default(),
        server_usage: None,
        hardware_counters: None,
        disk_bytes: 0,
        error,
    }
}

fn execute_phase(
    backend: &dyn Backend,
    args: &CommonArgs,
    workload: &Workload,
    keyspace: &KeySpace,
    model: &model::RecordGenerator,
    budget: u64,
    time_limit: Option<Duration>,
) -> Result<output::WorkloadReport> {
    let threads = args.threads[0].0.get();
    keyspace.workers(threads);
    let barrier = Barrier::new(threads);
    let start = OnceLock::new();
    let cancelled = AtomicBool::new(false);
    let sampler = ResourceSampler::start();
    let mut scan_ranges = Vec::new_in(System);
    if workload.operations[0].0 == Operation::FullScan {
        keyspace.survivors(&mut scan_ranges);
        scan_ranges.push(keyspace.live());
        scan_ranges.retain(|range: &Range<u64>| !range.is_empty());
    }
    let scan_ranges = scan_ranges.as_slice();
    let result = std::thread::scope(|scope| {
        let mut handles = Vec::with_capacity_in(threads, System);
        for thread in 0..threads {
            let barrier = &barrier;
            let start = &start;
            let cancelled = &cancelled;
            handles.push(scope.spawn(move || {
                let session = backend.session();
                let total = match workload.operations[0].0 {
                    Operation::BulkLoad | Operation::Ingest => args.records[0],
                    Operation::FullScan => {
                        let span = scan_span(scan_ranges);
                        span.end - span.start
                    }
                    _ => budget,
                };
                let target = total / threads as u64 + u64::from((thread as u64) < total % threads as u64);
                let buffers = WorkerBuffers::new(
                    args,
                    workload,
                    model,
                    target,
                    time_limit.filter(|_| {
                        !matches!(
                            workload.operations[0].0,
                            Operation::BulkLoad | Operation::Ingest | Operation::FullScan
                        )
                    }),
                );
                if barrier.wait().is_leader() {
                    let _ = start.set(Instant::now());
                }
                barrier.wait();
                let measurements = match (session, buffers) {
                    (Ok(mut session), Ok(buffers)) => run_worker(
                        session.as_mut(),
                        args,
                        workload,
                        keyspace,
                        model,
                        scan_ranges,
                        budget,
                        time_limit,
                        thread,
                        *start.get().unwrap(),
                        cancelled,
                        buffers,
                    ),
                    (Err(error), _) | (_, Err(error)) => {
                        cancelled.store(true, Ordering::Relaxed);
                        WorkloadMeasurements {
                            failed: 1,
                            error: Some(error),
                            ..Default::default()
                        }
                    }
                };
                measurements
            }));
        }
        let mut total = WorkloadMeasurements::default();
        for handle in handles {
            total.merge(handle.join().map_err(|_| "benchmark worker panicked")?)?;
        }
        Ok::<_, String>(total)
    });
    let usage = sampler.stop()?;
    let measurements = result?;
    let elapsed = measurements.elapsed.as_secs_f64();
    let mut phase = empty_phase(
        workload,
        if measurements.error.is_some() {
            "failed"
        } else {
            "completed"
        },
        measurements.error.clone(),
    );
    phase.elapsed_seconds = elapsed;
    phase.calls = measurements.calls;
    phase.entries = measurements.entries;
    phase.throughput = measurements.entries as f64 / elapsed.max(f64::MIN_POSITIVE);
    phase.missing = measurements.missing;
    phase.failed = measurements.failed;
    phase.aborted = measurements.aborted;
    phase.corrupted = measurements.corrupted;
    phase.processed_bytes = measurements.processed_bytes;
    phase.latency = measurements.latencies();
    phase.hardware_counters = measurements.hardware_counters;
    phase.timeline_entries = measurements.timeline;
    phase.timeline_buffer_growths = measurements.timeline_buffer_growths;
    phase.client_usage = usage;
    Ok(phase)
}

enum WorkerSession<'a> {
    KeyValue(&'a mut dyn BackendSession),
    Documents(&'a mut dyn backend::DocumentSession),
    Graph(&'a mut dyn backend::GraphSession),
}
impl<'a> WorkerSession<'a> {
    fn select(session: &'a mut dyn BackendSession, data_model: DataModel) -> Result<Self> {
        match data_model {
            DataModel::KeyValue => Ok(Self::KeyValue(session)),
            DataModel::Documents => session
                .documents()
                .map(Self::Documents)
                .ok_or("document records unsupported".into()),
            DataModel::Graph => session
                .graph()
                .map(Self::Graph)
                .ok_or("graph records unsupported".into()),
        }
    }
    fn transaction(&mut self) -> &mut dyn backend::TransactionSession {
        match self {
            Self::KeyValue(s) => *s,
            Self::Documents(s) => *s,
            Self::Graph(s) => *s,
        }
    }
    fn delete(&mut self, keys: &[Key]) -> Result<usize> {
        match self {
            Self::KeyValue(s) => s.delete(keys),
            Self::Documents(s) => s.delete(keys),
            Self::Graph(s) => s.delete(keys),
        }
    }
}
enum WorkerRecords {
    KeyValue {
        input: RecordBatch,
        output: RecordBatch,
    },
    Documents {
        input: backend::DocumentBatch,
        output: backend::DocumentBatch,
        patches: Vec<backend::DocumentPatch, System>,
    },
    Graph {
        input: backend::GraphBatch,
        output: backend::GraphBatch,
        patches: Vec<backend::GraphPatch, System>,
        scratch: Vec<backend::GraphEdge, System>,
    },
}
impl WorkerRecords {
    fn new(data_model: DataModel, rows: usize, generator: &model::RecordGenerator) -> Result<Self> {
        Ok(match data_model {
            DataModel::KeyValue => {
                let bytes = rows
                    .checked_mul(generator.max_value_size())
                    .ok_or("record buffers exceed address space")?;
                Self::KeyValue {
                    input: RecordBatch::new(rows, bytes),
                    output: RecordBatch::new(rows, bytes),
                }
            }
            DataModel::Documents => {
                let bytes = rows
                    .checked_mul(generator.max_value_size())
                    .and_then(|n| n.checked_mul(2))
                    .ok_or("document buffers exceed address space")?;
                let mut patches = Vec::with_capacity_in(rows, System);
                patches.resize(rows, backend::DocumentPatch::default());
                Self::Documents {
                    input: backend::DocumentBatch::new(rows, bytes),
                    output: backend::DocumentBatch::new(rows, bytes),
                    patches,
                }
            }
            DataModel::Graph => {
                let edges = rows
                    .checked_mul(generator.degree())
                    .ok_or("graph buffers exceed address space")?;
                let mut patches = Vec::with_capacity_in(rows, System);
                patches.resize(rows, backend::GraphPatch::default());
                let mut scratch = Vec::with_capacity_in(generator.degree(), System);
                scratch.resize(generator.degree(), backend::GraphEdge::default());
                Self::Graph {
                    input: backend::GraphBatch::new(rows, edges),
                    output: backend::GraphBatch::new(rows, edges),
                    patches,
                    scratch,
                }
            }
        })
    }
    fn prepare(
        &mut self,
        generator: &model::RecordGenerator,
        keys: &[Key],
        operation: Operation,
        targets: model::Targets<'_>,
        rng: &mut RandomGenerator,
    ) -> Result<()> {
        let updating = operation == Operation::Update;
        match self {
            Self::KeyValue { input, .. } => {
                let mut out = input.as_output();
                for &key in keys {
                    generator.fill_value(
                        key,
                        if operation.loads() {
                            0
                        } else {
                            rng.next_u64() & i64::MAX as u64
                        },
                        &mut out,
                    )?;
                }
            }
            Self::Documents { input, patches, .. } => {
                if updating {
                    for patch in &mut patches[..keys.len()] {
                        patch.score = rng.next_u64() & i64::MAX as u64;
                    }
                } else {
                    let mut out = input.as_output();
                    for &key in keys {
                        generator.fill_document(
                            key,
                            if operation.loads() {
                                0
                            } else {
                                rng.next_u64() & i64::MAX as u64
                            },
                            &mut out,
                        )?;
                    }
                }
            }
            Self::Graph {
                input,
                patches,
                scratch,
                ..
            } => {
                if updating {
                    for (index, &key) in keys.iter().enumerate() {
                        patches[index] = generator.graph_patch(key, rng.next_u64(), targets, scratch);
                    }
                } else {
                    let mut out = input.as_output();
                    for &key in keys {
                        generator.fill_vertex(
                            key,
                            if operation.loads() { 0 } else { rng.next_u64() },
                            targets,
                            scratch,
                            &mut out,
                        )?;
                    }
                }
            }
        }
        Ok(())
    }
    fn modify(&mut self, generator: &model::RecordGenerator, keys: &[Key], targets: model::Targets<'_>) -> Result<()> {
        match self {
            Self::KeyValue { input, output } => {
                let values = output.as_input();
                let mut out = input.as_output();
                for (index, &key) in keys.iter().enumerate() {
                    let value = values.get(index).ok_or("missing read-modify-write value")?;
                    let header = value.get(16..24).ok_or("truncated read-modify-write header")?;
                    let version = u64::from_be_bytes(header.try_into().unwrap());
                    generator.fill_value(key, model::next_version(version), &mut out)?;
                }
            }
            Self::Documents { output, patches, .. } => {
                let values = output.as_input();
                for (index, patch) in patches[..keys.len()].iter_mut().enumerate() {
                    patch.score =
                        model::next_version(values.get(index).ok_or("missing read-modify-write document")?.score);
                }
            }
            Self::Graph {
                output,
                patches,
                scratch,
                ..
            } => {
                let values = output.as_input();
                for (index, &key) in keys.iter().enumerate() {
                    let version =
                        model::next_version(values.get(index).ok_or("missing read-modify-write vertex")?.version);
                    patches[index] = generator.graph_patch(key, version, targets, scratch);
                }
            }
        }
        Ok(())
    }
    fn read(&mut self, session: &mut WorkerSession<'_>, keys: &[Key]) -> Result<usize> {
        match (self, session) {
            (Self::KeyValue { output, .. }, WorkerSession::KeyValue(s)) => s.read(keys, &mut output.as_output()),
            (Self::Documents { output, .. }, WorkerSession::Documents(s)) => s.read(keys, &mut output.as_output()),
            (Self::Graph { output, .. }, WorkerSession::Graph(s)) => s.read(keys, &mut output.as_output()),
            _ => unreachable!(),
        }
    }
    fn write(&mut self, session: &mut WorkerSession<'_>, keys: &[Key], operation: Operation) -> Result<usize> {
        match (self, session) {
            (Self::KeyValue { input, .. }, WorkerSession::KeyValue(s)) => match operation {
                Operation::Ingest => s.bulk_load(keys, &input.as_input()),
                Operation::Insert | Operation::BulkLoad => s.insert(keys, &input.as_input()),
                _ => s.update(keys, &input.as_input()),
            },
            (Self::Documents { input, patches, .. }, WorkerSession::Documents(s)) => match operation {
                Operation::Ingest => s.bulk_load(keys, &input.as_input()),
                Operation::Insert | Operation::BulkLoad => s.insert(keys, &input.as_input()),
                _ => s.update(keys, &patches[..keys.len()]),
            },
            (Self::Graph { input, patches, .. }, WorkerSession::Graph(s)) => match operation {
                Operation::Ingest => s.bulk_load(keys, &input.as_input()),
                Operation::Insert | Operation::BulkLoad => s.insert(keys, &input.as_input()),
                _ => s.update(keys, &patches[..keys.len()]),
            },
            _ => unreachable!(),
        }
    }
    fn range_read(
        &mut self,
        session: &mut WorkerSession<'_>,
        start: Key,
        limit: usize,
        keys: &mut backend::KeysOutput<'_>,
    ) -> Result<usize> {
        match (self, session) {
            (Self::KeyValue { output, .. }, WorkerSession::KeyValue(s)) => {
                s.range_read(start, limit, keys, &mut output.as_output())
            }
            (Self::Documents { output, .. }, WorkerSession::Documents(s)) => {
                s.range_read(start, limit, keys, &mut output.as_output())
            }
            (Self::Graph { output, .. }, WorkerSession::Graph(s)) => {
                s.range_read(start, limit, keys, &mut output.as_output())
            }
            _ => unreachable!(),
        }
    }
    fn verify(
        &mut self,
        generator: &model::RecordGenerator,
        keys: &[Key],
        affected: usize,
        targets: model::Targets<'_>,
        verify: bool,
    ) -> Result<()> {
        let (rows, found) = match self {
            Self::KeyValue { output, .. } => {
                let rows = output.as_input();
                if verify {
                    for (index, &key) in keys.iter().enumerate().take(rows.len()) {
                        if let Some(value) = rows.get(index) {
                            generator.verify_value(key, value)?;
                        }
                    }
                }
                (rows.len(), rows.found.iter().filter(|&&f| f).count())
            }
            Self::Documents { output, .. } => {
                let rows = output.as_input();
                if verify {
                    for (index, &key) in keys.iter().enumerate().take(rows.len()) {
                        if let Some(value) = rows.get(index) {
                            generator.verify_document(key, value)?;
                        }
                    }
                }
                (rows.len(), rows.payloads.found.iter().filter(|&&f| f).count())
            }
            Self::Graph { output, scratch, .. } => {
                let rows = output.as_input();
                if verify {
                    for (index, &key) in keys.iter().enumerate().take(rows.len()) {
                        if let Some(value) = rows.get(index) {
                            generator.verify_vertex(key, value, targets, scratch)?;
                        }
                    }
                }
                (rows.len(), rows.found.iter().filter(|&&f| f).count())
            }
        };
        if rows != keys.len() || found != affected {
            return Err("backend results do not match requested rows".into());
        }
        Ok(())
    }
    fn bytes(&self, operation: Operation, rows: usize) -> u64 {
        let writing = matches!(
            operation,
            Operation::Insert
                | Operation::BulkLoad
                | Operation::Ingest
                | Operation::Update
                | Operation::ReadModifyWrite
        );
        let updating = matches!(operation, Operation::Update | Operation::ReadModifyWrite);
        match self {
            Self::KeyValue { input, output } => (if writing { input } else { output }).as_input().bytes.len() as u64,
            Self::Documents { input, output, .. } => {
                if updating {
                    rows as u64 * 8
                } else {
                    let batch = (if writing { input } else { output }).as_input();
                    batch.payloads.bytes.len() as u64 + batch.len() as u64 * 8
                }
            }
            Self::Graph { input, output, .. } => {
                if updating {
                    rows as u64 * 24
                } else {
                    let batch = (if writing { input } else { output }).as_input();
                    batch.edges.len() as u64 * 20 + batch.len() as u64 * 8
                }
            }
        }
    }
}
struct WorkerBuffers {
    records: WorkerRecords,
    keys: Vec<Key, System>,
    scanned: Vec<Key, System>,
    selected: Vec<u64, System>,
    measurements: WorkloadMeasurements,
}
impl WorkerBuffers {
    fn new(
        args: &CommonArgs,
        workload: &Workload,
        generator: &model::RecordGenerator,
        target: u64,
        time_limit: Option<Duration>,
    ) -> Result<Self> {
        let batch = workload
            .range_size
            .as_ref()
            .map_or(workload.batch_size, |range| *range.end())
            .max(workload.batch_size);
        let rows = if time_limit.is_some() {
            batch
        } else {
            batch.min(target.max(1) as usize)
        };
        let mut scanned = Vec::with_capacity_in(rows, System);
        scanned.resize(rows, Key::nil());
        let slots = rows
            .checked_mul(2)
            .and_then(usize::checked_next_power_of_two)
            .ok_or("batch size exceeds address space")?;
        let mut selected = Vec::with_capacity_in(slots, System);
        selected.resize(slots, u64::MAX);
        let histogram_names = workload.operations.iter().map(|(operation, _)| *operation);
        let timeline = match time_limit {
            Some(limit) => usize::try_from(limit.as_secs())
                .ok()
                .and_then(|seconds| seconds.checked_add(2))
                .ok_or("timeline exceeds address space")?,
            None => 3600,
        };
        Ok(Self {
            records: WorkerRecords::new(args.data_model, rows, generator)?,
            keys: Vec::with_capacity_in(rows, System),
            scanned,
            selected,
            measurements: WorkloadMeasurements::new(histogram_names, args.calls_per_transaction.is_some(), timeline)?,
        })
    }
    fn select(&mut self, key: u64) -> bool {
        let mask = self.selected.len() - 1;
        let mut slot = (key.wrapping_mul(0x9e3779b97f4a7c15) >> 32) as usize & mask;
        loop {
            let value = self.selected[slot];
            if value == key {
                return false;
            }
            if value == u64::MAX {
                self.selected[slot] = key;
                return true;
            }
            slot = (slot + 1) & mask;
        }
    }
}
/// A transaction group's counts and key ranges, published on commit or recorded aborted.
struct PendingGroup {
    entries: u64,
    missing: u64,
    bytes: u64,
    inserts: Vec<Range<u64>, System>,
    deletes: Vec<Range<u64>, System>,
}

impl PendingGroup {
    fn stage(&mut self, inserted: Range<u64>, deleted: Range<u64>) -> Result<()> {
        if !inserted.is_empty() {
            self.inserts.try_reserve(1).map_err(|error| error.to_string())?;
            self.inserts.push(inserted);
        }
        if !deleted.is_empty() {
            self.deletes.try_reserve(1).map_err(|error| error.to_string())?;
            self.deletes.push(deleted);
        }
        Ok(())
    }
    fn clear(&mut self) {
        (self.entries, self.missing, self.bytes) = (0, 0, 0);
        self.inserts.clear();
        self.deletes.clear();
    }
}

/// The ordinals from the first scan range's start to the last one's end.
fn scan_span(scan_ranges: &[Range<u64>]) -> Range<u64> {
    scan_ranges
        .first()
        .zip(scan_ranges.last())
        .map_or(0..0, |(first, last)| first.start..last.end)
}

#[allow(clippy::too_many_arguments)]
fn run_worker(
    session: &mut dyn BackendSession,
    args: &CommonArgs,
    workload: &Workload,
    keyspace: &KeySpace,
    generator: &model::RecordGenerator,
    scan_ranges: &[Range<u64>],
    budget: u64,
    time_limit: Option<Duration>,
    thread: usize,
    start: Instant,
    cancelled: &AtomicBool,
    mut buffers: WorkerBuffers,
) -> WorkloadMeasurements {
    let threads = args.threads[0].0.get() as u64;
    let bulk_load = workload.operations[0].0.loads();
    let full_scan = workload.operations[0].0 == Operation::FullScan;
    let mut snapshot = keyspace.live();
    let span = scan_span(scan_ranges);
    let total = if bulk_load {
        args.records[0]
    } else if full_scan {
        span.end - span.start
    } else {
        budget
    };
    let target = total / threads + u64::from((thread as u64) < total % threads);
    let origin = if full_scan { span.start } else { snapshot.start };
    let mut scan_start = origin + (total / threads) * thread as u64 + (thread as u64).min(total % threads);
    let scan_end = scan_start + target;
    let timed = time_limit.filter(|_| !bulk_load && !full_scan);
    let mut rng = RandomGenerator::new(derive_seed(args.seed.into(), &workload.name, thread));
    let mut pending = PendingGroup {
        entries: 0,
        missing: 0,
        bytes: 0,
        inserts: Vec::new_in(System),
        deletes: Vec::new_in(System),
    };
    let mut aborted = Vec::new_in(System);
    if full_scan {
        keyspace.aborted(&mut aborted);
    }
    let written = |ordinal: &u64| {
        let next = aborted.partition_point(|hole: &Range<u64>| hole.end <= *ordinal);
        aborted.get(next).is_none_or(|hole| *ordinal < hole.start)
    };
    let graph = args.data_model == DataModel::Graph;
    let mut survivors = Vec::new_in(System);
    if graph {
        keyspace.survivors(&mut survivors);
    }
    let mut attempted = 0;
    let mut calls = 0u64;
    let mut transaction_calls = 0;
    let mut in_transaction = false;
    let mut performance_counters = None;
    let mut session = match WorkerSession::select(session, args.data_model) {
        Ok(s) => s,
        Err(error) => {
            buffers.measurements.failed = 1;
            buffers.measurements.error = Some(error);
            cancelled.store(true, Ordering::Relaxed);
            return buffers.measurements;
        }
    };
    let result = (|| -> Result<()> {
        if args.perf_counters {
            performance_counters = Some(perf_counters::PerfCounters::start().map_err(|e| e.to_string())?);
        }
        loop {
            if cancelled.load(Ordering::Relaxed)
                || timed.is_some_and(|limit| start.elapsed() >= limit)
                || timed.is_none() && attempted >= target
            {
                break;
            }
            let scheduled = if let Some(rate) = args.calls_per_second {
                let seconds = (calls as f64 * threads as f64 + thread as f64) / rate;
                let seconds = timed.map_or(seconds, |limit| seconds.min(limit.as_secs_f64()));
                let delay =
                    Duration::try_from_secs_f64(seconds).map_err(|_| "rate schedule exceeds supported duration")?;
                let scheduled = start
                    .checked_add(delay)
                    .ok_or("rate schedule exceeds supported duration")?;
                while let Some(wait) = scheduled.checked_duration_since(Instant::now()) {
                    if cancelled.load(Ordering::Relaxed) {
                        break;
                    }
                    std::thread::sleep(wait.min(Duration::from_millis(10)));
                }
                if cancelled.load(Ordering::Relaxed) || timed.is_some_and(|limit| start.elapsed() >= limit) {
                    break;
                }
                scheduled
            } else {
                Instant::now()
            };
            let operation = workload.choose(&mut rng);
            if calls.is_multiple_of(256) {
                snapshot = keyspace.live();
                if graph {
                    keyspace.survivors(&mut survivors);
                }
            }
            let targets = model::Targets {
                floor: snapshot.start,
                survivors: &survivors,
            };
            let batch = if operation == Operation::RangeRead {
                workload.range_size.as_ref().map_or(workload.batch_size, |range| {
                    *range.start() + rng.below((range.end() - range.start() + 1) as u64) as usize
                })
            } else if operation == Operation::Insert && workload.operations.len() > 1 {
                1
            } else {
                workload.batch_size
            };
            let mut count = batch as u64;
            if timed.is_none() {
                count = count.min(target - attempted);
            }
            buffers.keys.clear();
            let mut reserved = 0..0;
            let mut deleted = 0..0;
            if operation == Operation::Insert || operation.loads() {
                reserved = keyspace.reserve(thread, count)?;
                if reserved.end > generator.keys().capacity() {
                    return Err(format!("keys end at ordinal {}", generator.keys().capacity()));
                }
                buffers
                    .keys
                    .extend(reserved.clone().map(|ordinal| generator.keys().encode(ordinal)));
            } else if operation == Operation::Delete {
                deleted = keyspace.delete_oldest(count);
                buffers
                    .keys
                    .extend(deleted.clone().map(|ordinal| generator.keys().encode(ordinal)));
                count = buffers.keys.len() as u64;
                if count == 0 {
                    break;
                }
            } else if full_scan {
                let next = scan_ranges.partition_point(|range| range.end <= scan_start);
                let Some(range) = scan_ranges.get(next).filter(|range| range.start < scan_end) else {
                    break;
                };
                let first = scan_start.max(range.start);
                attempted += first - scan_start;
                scan_start = first;
                count = count.min(range.end.min(scan_end) - scan_start);
                buffers.keys.push(generator.keys().encode(scan_start));
            } else {
                let live_count = snapshot.end - snapshot.start;
                if live_count == 0 {
                    return Err("workload requires existing records; start with bulk-load".into());
                }
                if operation == Operation::Read {
                    count = count.min(live_count);
                }
                let distinct = if operation == Operation::Read { count } else { 1 };
                if distinct == 1 {
                    buffers.keys.push(
                        generator
                            .keys()
                            .encode(rng.sample(workload.distribution, snapshot.clone()).unwrap()),
                    );
                } else if distinct == live_count {
                    buffers
                        .keys
                        .extend(snapshot.clone().map(|ordinal| generator.keys().encode(ordinal)));
                    for index in (1..buffers.keys.len()).rev() {
                        buffers.keys.swap(index, rng.below(index as u64 + 1) as usize);
                    }
                } else {
                    buffers.selected.fill(u64::MAX);
                    let wrap = |ordinal: u64| {
                        if ordinal + 1 == snapshot.end {
                            snapshot.start
                        } else {
                            ordinal + 1
                        }
                    };
                    while buffers.keys.len() < distinct as usize {
                        let mut samples =
                            std::iter::repeat_with(|| rng.sample(workload.distribution, snapshot.clone()).unwrap());
                        // Past 16 rejected draws, one more draw starts a walk to the next unselected ordinal.
                        let ordinal = match samples.by_ref().take(16).find(|&ordinal| buffers.select(ordinal)) {
                            Some(ordinal) => ordinal,
                            None => std::iter::successors(samples.next(), |&ordinal| Some(wrap(ordinal)))
                                .find(|&ordinal| buffers.select(ordinal))
                                .expect("fewer distinct ordinals requested than are live"),
                        };
                        buffers.keys.push(generator.keys().encode(ordinal));
                    }
                }
            }
            if matches!(operation, Operation::Insert | Operation::Update) || operation.loads() {
                buffers
                    .records
                    .prepare(generator, &buffers.keys, operation, targets, &mut rng)?;
            }
            let limit = match full_scan {
                true => (scan_start..scan_start + count).filter(written).count() as u64,
                false => count,
            };
            if full_scan && limit == 0 {
                buffers.measurements.publish(start.elapsed(), 0, count, 0);
                scan_start += count;
                attempted += count;
                continue;
            }
            if args.calls_per_transaction.is_some() && !in_transaction {
                session.transaction().begin()?;
                in_transaction = true;
            }
            let call_start = Instant::now();
            let mut storage_time = Duration::ZERO;
            let mut scan_count = 0;
            let call = (|| -> Result<usize> {
                match operation {
                    Operation::Insert | Operation::BulkLoad | Operation::Ingest | Operation::Update => {
                        buffers.records.write(&mut session, &buffers.keys, operation)
                    }
                    Operation::Delete => session.delete(&buffers.keys),
                    Operation::Read => buffers.records.read(&mut session, &buffers.keys),
                    Operation::ReadModifyWrite => {
                        let before = Instant::now();
                        let result = buffers.records.read(&mut session, &buffers.keys);
                        storage_time += before.elapsed();
                        let found = result?;
                        buffers.measurements.count_corruption(buffers.records.verify(
                            generator,
                            &buffers.keys,
                            found,
                            targets,
                            args.verify == Verify::Values,
                        ))?;
                        if found != buffers.keys.len() {
                            return Ok(0);
                        }
                        buffers.records.modify(generator, &buffers.keys, targets)?;
                        let before = Instant::now();
                        let result = buffers.records.write(&mut session, &buffers.keys, Operation::Update);
                        storage_time += before.elapsed();
                        result
                    }
                    Operation::RangeRead | Operation::FullScan => {
                        let mut keys = backend::KeysOutput::new(&mut buffers.scanned);
                        let result = if operation == Operation::RangeRead {
                            if let WorkerSession::Graph(graph) = &mut session {
                                graph.expand_neighbors(buffers.keys[0], count as usize, &mut keys)
                            } else {
                                buffers
                                    .records
                                    .range_read(&mut session, buffers.keys[0], count as usize, &mut keys)
                            }
                        } else {
                            buffers
                                .records
                                .range_read(&mut session, buffers.keys[0], limit as usize, &mut keys)
                        };
                        scan_count = keys.len();
                        result
                    }
                }
            })();
            let latency = if args.calls_per_second.is_some() {
                scheduled.elapsed()
            } else if operation == Operation::ReadModifyWrite {
                storage_time
            } else {
                call_start.elapsed()
            };
            buffers.measurements.record_attempt(operation, latency)?;
            let affected = match call {
                Err(error) if error == CONFLICT => {
                    buffers.measurements.aborted += count;
                    if in_transaction {
                        session.transaction().rollback()?;
                        in_transaction = false;
                        transaction_calls = 0;
                    }
                    pending.stage(reserved, deleted)?;
                    abort_group(keyspace, thread, &mut pending, &mut buffers.measurements)?;
                    if full_scan {
                        scan_start += count;
                    }
                    attempted += count;
                    calls += 1;
                    continue;
                }
                call => call? as u64,
            };
            if affected > count {
                return Err("backend returned more entries than requested".into());
            }
            if (operation == Operation::Insert || operation.loads()) && affected != count {
                return Err("backend did not insert the complete reserved key range".into());
            }
            if operation == Operation::Read {
                buffers.measurements.count_corruption(buffers.records.verify(
                    generator,
                    &buffers.keys,
                    affected as usize,
                    targets,
                    args.verify == Verify::Values,
                ))?;
            }
            if matches!(operation, Operation::RangeRead | Operation::FullScan) {
                let keys = &buffers.scanned[..scan_count];
                if scan_count != affected as usize {
                    return Err("range key count differs from affected count".into());
                }
                if args.data_model == DataModel::Graph && operation == Operation::RangeRead {
                    for (index, key) in keys.iter().enumerate() {
                        if *key == buffers.keys[0] || keys[..index].contains(key) {
                            return Err("invalid graph expansion".into());
                        }
                    }
                } else {
                    if keys.windows(2).any(|pair| pair[0] >= pair[1])
                        || keys.first().is_some_and(|key| *key < buffers.keys[0])
                    {
                        return Err("range keys must be unique, ascending, and at least start".into());
                    }
                    if full_scan
                        && !keys
                            .iter()
                            .map(|&key| generator.keys().decode(key))
                            .eq((scan_start..scan_start + count).filter(written).map(Some))
                    {
                        return Err("full scan crossed its shard or skipped an existing key".into());
                    }
                    buffers.measurements.count_corruption(buffers.records.verify(
                        generator,
                        keys,
                        affected as usize,
                        targets,
                        args.verify == Verify::Values,
                    ))?;
                }
                if full_scan {
                    if affected != limit {
                        return Err("full scan ended before expected record count".into());
                    }
                    scan_start = scan_start.checked_add(count).ok_or("scan key overflow")?;
                }
            }
            let bytes = if affected == 0
                || operation == Operation::Delete
                || args.data_model == DataModel::Graph && operation == Operation::RangeRead
            {
                0
            } else {
                buffers.records.bytes(operation, affected as usize)
            };
            if args.calls_per_transaction.is_some() {
                pending.stage(reserved, deleted)?;
                pending.entries += affected;
                pending.missing += count - affected;
                pending.bytes += bytes;
            } else {
                buffers
                    .measurements
                    .publish(start.elapsed(), affected, count - affected, bytes);
                if operation == Operation::Insert || operation.loads() {
                    keyspace.acknowledge(thread)?;
                }
            }
            attempted += count;
            calls += 1;
            if args.calls_per_transaction.is_some() {
                transaction_calls += 1;
                if Some(transaction_calls) == args.calls_per_transaction {
                    commit(
                        &mut session,
                        keyspace,
                        thread,
                        &mut pending,
                        &mut buffers.measurements,
                        start,
                    )?;
                    in_transaction = false;
                    transaction_calls = 0;
                }
            }
        }
        if in_transaction {
            commit(
                &mut session,
                keyspace,
                thread,
                &mut pending,
                &mut buffers.measurements,
                start,
            )?;
            in_transaction = false;
        }
        Ok(())
    })();
    if let Err(error) = result {
        cancelled.store(true, Ordering::Relaxed);
        if in_transaction {
            let _ = session.transaction().rollback();
            buffers.measurements.aborted += pending.entries;
        }
        buffers.measurements.failed += 1;
        buffers.measurements.error = Some(error);
    }
    buffers.measurements.elapsed = start.elapsed();
    if let Some(counters) = performance_counters {
        match counters.finish() {
            Ok(sample) => buffers.measurements.hardware_counters = Some(sample),
            Err(error) => {
                cancelled.store(true, Ordering::Relaxed);
                buffers.measurements.failed += 1;
                if buffers.measurements.error.is_none() {
                    buffers.measurements.error = Some(error.to_string());
                }
            }
        }
    }
    buffers.measurements
}
/// Records a group a concurrent transaction beat: its entries aborted, its inserts unwritten, its deletes alive.
fn abort_group(
    keyspace: &KeySpace,
    thread: usize,
    pending: &mut PendingGroup,
    measurements: &mut WorkloadMeasurements,
) -> Result<()> {
    measurements.aborted += pending.entries + pending.missing;
    if !pending.deletes.is_empty() {
        keyspace.survive(&pending.deletes);
    }
    if !pending.inserts.is_empty() {
        keyspace.abort(thread, &pending.inserts)?;
    }
    pending.clear();
    Ok(())
}
/// Commits the group, or records it aborted when a concurrent transaction beats the commit.
fn commit(
    session: &mut WorkerSession<'_>,
    keyspace: &KeySpace,
    thread: usize,
    pending: &mut PendingGroup,
    measurements: &mut WorkloadMeasurements,
    start: Instant,
) -> Result<()> {
    let before = Instant::now();
    let result = session.transaction().commit();
    measurements.record_commit(before.elapsed())?;
    if result.as_ref().is_err_and(|error| error == CONFLICT) {
        let _ = session.transaction().rollback();
        return abort_group(keyspace, thread, pending, measurements);
    }
    result?;
    keyspace.acknowledge(thread)?;
    measurements.publish(start.elapsed(), pending.entries, pending.missing, pending.bytes);
    pending.clear();
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::{
        collections::BTreeMap,
        sync::{atomic::AtomicUsize, Arc, Mutex},
    };

    use clap::Parser;

    use super::*;

    #[derive(Parser)]
    struct Cli {
        #[command(flatten)]
        args: CommonArgs,
    }

    #[derive(Clone, Default)]
    struct Memory {
        rows: Arc<Mutex<BTreeMap<Key, Vec<u8>>>>,
        commits: Arc<AtomicUsize>,
        commit_error: Option<&'static str>,
        conflict: Option<Key>,
        corrupt: bool,
        ranges: bool,
        data_dirs: bool,
    }
    struct MemorySession<'a> {
        backend: &'a Memory,
        pending: Option<BTreeMap<Key, Option<Vec<u8>>>>,
    }
    impl Backend for Memory {
        fn metadata(&self) -> BTreeMap<String, serde_json::Value> {
            BTreeMap::new()
        }
        fn capabilities(&self) -> BackendCapabilities {
            BackendCapabilities {
                ordered_ranges: self.ranges,
                transactions: true,
                multiple_data_dirs: self.data_dirs,
                ..Default::default()
            }
        }
        fn session(&self) -> Result<Box<dyn BackendSession + '_, System>> {
            Ok(Box::new_in(
                MemorySession {
                    backend: self,
                    pending: None,
                },
                System,
            ))
        }
        fn flush(&self) -> Result<()> {
            Ok(())
        }
        fn disk_bytes(&self) -> Result<u64> {
            Ok(0)
        }
    }
    impl MemorySession<'_> {
        fn get(&self, key: &Key) -> Option<Vec<u8>> {
            if let Some(value) = self.pending.as_ref().and_then(|pending| pending.get(key)) {
                return value.clone();
            }
            self.backend.rows.lock().unwrap().get(key).cloned()
        }
        fn put(&mut self, key: Key, value: Option<Vec<u8>>) {
            if let Some(pending) = &mut self.pending {
                pending.insert(key, value);
            } else if let Some(value) = value {
                self.backend.rows.lock().unwrap().insert(key, value);
            } else {
                self.backend.rows.lock().unwrap().remove(&key);
            }
        }
    }
    impl BackendSession for MemorySession<'_> {
        fn insert(&mut self, keys: &[Key], values: &backend::RecordInput<'_>) -> Result<usize> {
            if self.backend.conflict.is_some_and(|key| keys.contains(&key)) {
                return Err(CONFLICT.into());
            }
            for (index, &key) in keys.iter().enumerate() {
                if self.get(&key).is_some() {
                    return Err("duplicate insert".into());
                }
                self.put(key, Some(values.get(index).unwrap().to_vec()));
            }
            Ok(keys.len())
        }
        fn read(&mut self, keys: &[Key], output: &mut backend::RecordOutput<'_>) -> Result<usize> {
            output.clear();
            let mut found = 0;
            for key in keys {
                let mut value = self.get(key);
                if self.backend.corrupt {
                    if let Some(value) = &mut value {
                        value[0] ^= 1;
                    }
                }
                found += usize::from(value.is_some());
                output.push(value.as_deref())?;
            }
            Ok(found)
        }
        fn update(&mut self, keys: &[Key], values: &backend::RecordInput<'_>) -> Result<usize> {
            let mut found = 0;
            for (index, &key) in keys.iter().enumerate() {
                if self.get(&key).is_some() {
                    self.put(key, Some(values.get(index).unwrap().to_vec()));
                    found += 1;
                }
            }
            Ok(found)
        }
        fn delete(&mut self, keys: &[Key]) -> Result<usize> {
            if self.backend.conflict.is_some_and(|key| keys.contains(&key)) {
                return Err(CONFLICT.into());
            }
            let mut found = 0;
            for &key in keys {
                if self.get(&key).is_some() {
                    self.put(key, None);
                    found += 1;
                }
            }
            Ok(found)
        }
        fn range_read(
            &mut self,
            start: Key,
            limit: usize,
            keys: &mut backend::KeysOutput<'_>,
            output: &mut backend::RecordOutput<'_>,
        ) -> Result<usize> {
            keys.clear();
            output.clear();
            for (&key, value) in self.backend.rows.lock().unwrap().range(start..).take(limit) {
                keys.push(key)?;
                output.push(Some(value))?;
            }
            Ok(keys.len())
        }
    }
    impl backend::TransactionSession for MemorySession<'_> {
        fn begin(&mut self) -> Result<()> {
            self.pending = Some(BTreeMap::new());
            Ok(())
        }
        fn commit(&mut self) -> Result<()> {
            if let Some(error) = self.backend.commit_error {
                return Err(error.into());
            }
            std::thread::sleep(Duration::from_millis(5));
            let pending = self.pending.take().unwrap();
            for (key, value) in pending {
                self.put(key, value);
            }
            self.backend.commits.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }
        fn rollback(&mut self) -> Result<()> {
            self.pending = None;
            Ok(())
        }
    }
    fn args(extra: &[&str]) -> CommonArgs {
        let mut argv = vec!["test", "--records", "7", "--value-size", "32", "--warmup", "0s"];
        argv.extend_from_slice(extra);
        Cli::parse_from(argv).args
    }
    fn workloads(names: &str) -> Vec<Workload> {
        names.split(',').map(|name| name.parse().unwrap()).collect()
    }
    static KEYS: data::Keys = data::Keys::Generated(KeyType::U64);
    fn model() -> model::RecordGenerator<'static> {
        model::RecordGenerator::new(DataModel::KeyValue, &KEYS, 42, 32..=32, 7, 0).unwrap()
    }
    fn phase(
        backend: &Memory,
        args: &CommonArgs,
        workload: &str,
        keys: &KeySpace,
        model: &model::RecordGenerator,
        budget: u64,
    ) -> output::WorkloadReport {
        execute_phase(backend, args, &workload.parse().unwrap(), keys, model, budget, None).unwrap()
    }
    #[test]
    fn counts_take_decimal_suffixes_and_durations_take_digits() {
        assert_eq!(parse_count("1M"), Some(1_000_000));
        for invalid in ["18446744073709551615K", "1.5K", "-1", "+1", "K", "0", "1KB"] {
            assert_eq!(parse_count(invalid), None);
        }
        assert_eq!(parse_duration("10s"), Some(Duration::from_secs(10)));
        assert_eq!(parse_duration("10Ks"), None);
        assert_eq!(args(&["--memory-limit", "16GB"]).memory_limit, Some(16 << 30));
    }
    #[test]
    fn small_budgets_preserve_insert_uniqueness_and_scan_shards() {
        let args = args(&["--threads", "4"]);
        let model = model();
        for conflict in [None, Some(model.keys().encode(0))] {
            let backend = Memory {
                ranges: true,
                conflict,
                ..Default::default()
            };
            let keys = KeySpace::new(0);
            let loaded = phase(&backend, &args, "bulk-load", &keys, &model, 1);
            assert_eq!((loaded.entries + loaded.aborted, loaded.failed), (7, 0));
            assert_eq!(loaded.aborted > 0, conflict.is_some());
            assert_eq!(keys.live(), 0..7);
            let read = phase(&backend, &args, "batch-read-256", &keys, &model, 2);
            assert_eq!((read.entries + read.missing, read.calls), (2, 2));
            let mut aborted = Vec::new();
            keys.aborted(&mut aborted);
            let manifest: DataManifest = serde_json::from_value(serde_json::json!({
                "format": MANIFEST_FORMAT, "identity": "", "floor": 0, "next": 7, "aborted": aborted, "dirty": false,
            }))
            .unwrap();
            let keys =
                KeySpace::restore(manifest.floor..manifest.next, &manifest.aborted, &manifest.survivors).unwrap();
            let scan = phase(&backend, &args, "full-scan", &keys, &model, 1);
            assert_eq!(
                (scan.entries, scan.missing, scan.failed),
                (loaded.entries, loaded.aborted, 0)
            );
        }
    }
    #[test]
    fn transactions_publish_after_commit_and_failed_commits_publish_nothing() {
        let args = args(&["--calls-per-transaction", "2", "--threads", "1"]);
        let model = model();
        for commit_error in [None, Some("commit failed"), Some(CONFLICT)] {
            let backend = Memory {
                commit_error,
                ..Default::default()
            };
            let keys = KeySpace::new(0);
            let result = phase(&backend, &args, "bulk-load-2", &keys, &model, 7);
            if commit_error == Some(CONFLICT) {
                assert_eq!((result.entries, result.aborted, result.failed), (0, 7, 0));
                assert_eq!(keys.live(), 0..7);
                assert!(backend.rows.lock().unwrap().is_empty());
            } else if commit_error.is_some() {
                assert_eq!((result.entries, result.failed, result.aborted), (0, 1, 4));
                assert_eq!(result.calls, 3);
                assert_eq!(result.latency["commit"].count, 1);
                assert_eq!(result.latency["bulk-load"].count, 2);
                assert_eq!(keys.live(), 0..0);
                assert!(backend.rows.lock().unwrap().is_empty());
            } else {
                assert_eq!(result.entries, 7);
                assert_eq!(backend.commits.load(Ordering::Relaxed), 2);
                assert_eq!(result.latency["commit"].count, 2);
                assert!(result.elapsed_seconds >= 0.010);
                assert_eq!(keys.live(), 0..7);
            }
        }
        let backend = Memory {
            conflict: Some(model.keys().encode(2)),
            ..Default::default()
        };
        let keys = KeySpace::new(0);
        let result = phase(&backend, &args, "bulk-load-2", &keys, &model, 7);
        assert_eq!((result.entries, result.aborted, result.failed), (3, 4, 0));
        assert_eq!(keys.live(), 0..7);
        let rows = backend.rows.lock().unwrap();
        assert!((0..4).all(|ordinal| !rows.contains_key(&model.keys().encode(ordinal))));
        assert_eq!(rows.len(), 3);
    }
    #[test]
    fn read_modify_write_increments_observed_version_and_detects_corruption() {
        let mut backend = Memory::default();
        let args = args(&[]);
        let keys = KeySpace::new(0);
        let model = model();
        phase(&backend, &args, "bulk-load", &keys, &model, 7);
        let mut workload: Workload = "read-50-read-modify-write-50".parse().unwrap();
        workload.operations = vec![(Operation::ReadModifyWrite, 100)];
        let result = execute_phase(&backend, &args, &workload, &keys, &model, 1, None).unwrap();
        assert_eq!(result.entries, 1);
        let versions: u64 = backend
            .rows
            .lock()
            .unwrap()
            .values()
            .map(|value| u64::from_be_bytes(value[16..24].try_into().unwrap()))
            .sum();
        assert_eq!(versions, 1);
        backend.corrupt = true;
        let bad = phase(&backend, &args, "read", &keys, &model, 1);
        assert_eq!((bad.failed, bad.corrupted), (1, 1));
    }
    #[test]
    fn resumes_live_key_range_and_refuses_incomplete_mutations_or_different_backend_options() {
        let temp = tempfile::tempdir().unwrap();
        let mut backend = Memory {
            ranges: true,
            ..Default::default()
        };
        let mut args = args(&[
            "--workloads",
            "bulk-load,batch-insert-1,delete-oldest",
            "--entries",
            "2",
        ]);
        args.data_dir = vec![temp.path().join("data")];
        args.output = temp.path().join("results");
        run(args.clone(), (), &[], |_, _| Ok(Box::new_in(backend.clone(), System))).unwrap();
        let first = *backend.rows.lock().unwrap().keys().next().unwrap();
        assert_eq!(args.key_type.decode(first), Some(2));
        args.workloads = workloads("full-scan,batch-insert-1");
        run(args.clone(), (), &[], |_, _| Ok(Box::new_in(backend.clone(), System))).unwrap();
        assert_eq!(backend.rows.lock().unwrap().len(), 9);
        args.workloads = workloads("delete-oldest");
        let conflicted = Memory {
            conflict: Some(args.key_type.encode(2)),
            ..backend.clone()
        };
        run(args.clone(), (), &[], |_, _| {
            Ok(Box::new_in(conflicted.clone(), System))
        })
        .unwrap();
        let rows = backend
            .rows
            .lock()
            .unwrap()
            .keys()
            .filter_map(|&key| args.key_type.decode(key))
            .collect::<Vec<_>>();
        assert_eq!(rows, (2..=2).chain(4..11).collect::<Vec<_>>());
        args.workloads = workloads("full-scan");
        let mut scanned = args.clone();
        scanned.output = temp.path().join("scanned");
        run(scanned.clone(), (), &[], |_, _| {
            Ok(Box::new_in(backend.clone(), System))
        })
        .unwrap();
        let path = std::fs::read_dir(&scanned.output)
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        let report: serde_json::Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        assert_eq!(
            (
                report["phases"][0]["entries"].as_u64(),
                report["phases"][0]["missing"].as_u64()
            ),
            (Some(8), Some(0))
        );
        assert!(run(args.clone(), "different-server", &[], |_, _| Ok(Box::new_in(
            backend.clone(),
            System
        )))
        .unwrap_err()
        .contains("no existing"));
        args.workloads = workloads("batch-insert-1");
        args.calls_per_transaction = Some(1);
        backend.commit_error = Some("commit failed");
        assert!(run(args.clone(), (), &[], |_, _| Ok(Box::new_in(backend.clone(), System))).is_err());
        args.workloads = workloads("read");
        assert!(run(args, (), &[], |_, _| Ok(Box::new_in(backend.clone(), System)))
            .unwrap_err()
            .contains("interrupted"));
    }

    #[test]
    fn skipped_ranges_do_not_stop_the_chain_and_rate_respects_time_limit() {
        let temp = tempfile::tempdir().unwrap();
        let backend = Memory::default();
        let mut args = args(&[
            "--workloads",
            "bulk-load,range-read-256,batch-insert-1",
            "--entries",
            "1",
        ]);
        args.data_dir = vec![temp.path().join("data")];
        args.output = temp.path().join("results");
        run(args.clone(), (), &[], |_, _| Ok(Box::new_in(backend.clone(), System))).unwrap();
        assert_eq!(backend.rows.lock().unwrap().len(), 8);
        let first_path = std::fs::read_dir(&args.output).unwrap().next().unwrap().unwrap().path();
        let report: serde_json::Value = serde_json::from_slice(&std::fs::read(&first_path).unwrap()).unwrap();
        assert_eq!(report["schema_version"], 3);
        assert_eq!(report["config"]["warmup"], "0s");
        assert!(report["config"].get("time_limit").is_none());
        assert!(report["workload"].get("warmup").is_none() && report["workload"].get("time_limit").is_none());
        let mut limited = args.clone();
        limited.time_limit = Some(Duration::from_millis(10));
        run(limited, (), &[], |_, _| Ok(Box::new_in(Memory::default(), System))).unwrap();
        assert_eq!(std::fs::read_dir(&args.output).unwrap().count(), 2);
        let limited_path = std::fs::read_dir(&args.output)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|path| path != &first_path)
            .unwrap();
        let report: serde_json::Value = serde_json::from_slice(&std::fs::read(limited_path).unwrap()).unwrap();
        assert_eq!(report["config"]["time_limit"], "10ms");
        assert!(report["workload"].get("time_limit").is_none());
        args.calls_per_second = Some(0.01);
        let keys = KeySpace::new(8);
        let started = Instant::now();
        let result = execute_phase(
            &backend,
            &args,
            &"read".parse().unwrap(),
            &keys,
            &model(),
            100,
            Some(Duration::from_millis(20)),
        )
        .unwrap();
        assert_eq!(result.calls, 1);
        assert!(result.elapsed_seconds >= 0.020);
        assert!(result.throughput <= 50.0);
        assert!(started.elapsed() < Duration::from_secs(2));
    }

    #[test]
    fn further_data_dirs_mirror_the_first_and_need_a_backend_that_spreads() {
        let temp = tempfile::tempdir().unwrap();
        let (first, second) = (temp.path().join("first"), temp.path().join("second"));
        let data_dirs = format!("{},{}", first.display(), second.display());
        let mut args = args(&["--workloads", "bulk-load", "--data-dir", &data_dirs]);
        args.output = temp.path().join("results");
        let one = Memory::default();
        let refused = run(args.clone(), (), &[], |_, _| Ok(Box::new_in(one.clone(), System))).unwrap_err();
        assert!(refused.contains("one --data-dir"));
        let opened = Mutex::new(Vec::new());
        let open = |args: &CommonArgs, path: &Path| {
            opened
                .lock()
                .unwrap()
                .push((path.to_path_buf(), args.further_data_dirs(path)));
            let spreads = Memory {
                data_dirs: true,
                ..Default::default()
            };
            Ok(Box::new_in(spreads, System) as Box<dyn Backend, System>)
        };
        run(args.clone(), (), &[], open).unwrap();
        let (path, further) = opened.lock().unwrap()[0].clone();
        assert_eq!(further, [second.join(path.file_name().unwrap())]);
        assert!(path.starts_with(&first) && further[0].is_dir());
        std::fs::write(further[0].join("stale"), b"").unwrap();
        run(args.clone(), (), &[], open).unwrap();
        assert!(!further[0].join("stale").exists());
        std::fs::remove_dir_all(&path).unwrap();
        assert!(run(args, (), &[], open).unwrap_err().contains("unowned"));
    }
}
