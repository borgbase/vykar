//! The long simulation campaign (08 step 5): the wider bounded searches of
//! `sim_exhaustive::campaign_scenarios`, then random cases with seeds from
//! the clock, until a deadline. Workers take scenarios from one shared
//! counter, in the list's order, until [`SCENARIO_SHARE`] of the budget has
//! passed (a search still running then stops [`SEARCH_GRACE_SHARE`] later,
//! incomplete), and run random cases from then (or once the list is done)
//! until the deadline; the report says which scenarios completed, which
//! were cut short and which never started, per family. A campaign that ran
//! no random case fails; one of [`FULL_BUDGET`] or more also fails unless
//! every family completed a scenario and a K >= 2 search completed. A case with damage of an unknown shape is a
//! failure: its trace is written and the run fails at the end, after every
//! failure of the run was collected. Each worker's case in progress is on
//! disk, so a panic (or a CI timeout) leaves it replayable. The report
//! tallies the random cases by shape feature (client count, host plan,
//! faults, ...) with the signatures each showed, to steer the random mix.
//!
//! `make sim-campaign` runs it: `VYKAR_SIM_CAMPAIGN_SECS` (required; unset,
//! the test is a no-op), `VYKAR_SIM_JOBS` (default: the available
//! parallelism), `VYKAR_SIM_TRACE_DIR` and `VYKAR_SIM_RESUME_FILE`: a
//! JSON [`Resume`] the campaign starts its scenario lists from (missing or
//! unreadable: from the start) and writes the next start to at its end, so
//! campaigns too short for the whole list (the CI job after a push, which
//! caches the file between runs) cover it over several runs.

// The campaign reports on stderr; every other path asserts.
#![allow(clippy::print_stderr)]

use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};
use std::panic::AssertUnwindSafe;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use proptest::test_runner::{TestCaseError, TestError};

use super::sim_exhaustive::{
    CAMPAIGN_CANARY, SINGLE_WRITER_CAMPAIGN_K, SingleWriterRival, backup, campaign_scenarios,
    campaign_scenarios_from, next_campaign_start, single_writer_search,
};
use super::sim_explore::{Shape, campaign_cases, runner_with};
use crate::sim::driver::*;
use crate::sim::explore::{Bound, Control, explore_with};

/// Where a campaign starts its scenario lists
/// ([`campaign_scenarios_from`]): the name of the first K = 1 scenario
/// and of the first K >= 2 one; none: that list's start.
#[derive(Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct Resume {
    #[serde(default)]
    narrow: Option<String>,
    #[serde(default)]
    wide: Option<String>,
}

impl Resume {
    /// The resume file's start; the list's start when there is none or it
    /// does not parse (with a warning).
    fn read(path: &Path) -> Self {
        let Ok(bytes) = std::fs::read(path) else {
            return Self::default();
        };
        serde_json::from_slice(&bytes).unwrap_or_else(|e| {
            eprintln!(
                "campaign: WARNING: {} does not parse ({e}); starting over",
                path.display()
            );
            Self::default()
        })
    }

    /// After a campaign of `cfg` that produced `report`: the next start.
    fn next(cfg: &CampaignConfig, report: &CampaignReport) -> Self {
        let started: BTreeSet<&str> = report.searches.iter().map(|s| s.1.as_str()).collect();
        let (narrow, wide) = next_campaign_start(&cfg.scenarios, &started);
        Self { narrow, wide }
    }
}

/// Runs per search at most (a K = 3 search of three clients would
/// otherwise outlast any deadline check between searches).
const SEARCH_MAX_RUNS: usize = 200_000;

/// The share of the budget in which workers take new scenarios; the rest
/// is the random cases'.
const SCENARIO_SHARE: f64 = 0.6;

/// How much of the budget a search in progress at the scenario deadline
/// still gets before it stops, incomplete: the random cases keep their
/// share.
const SEARCH_GRACE_SHARE: f64 = 0.02;

/// From this budget on (the CI job's after a push, `.github/workflows/sim.yml`,
/// which must finish within an hour build included), a campaign fails
/// unless every family completed at least one scenario and at least one
/// K >= 2 search completed; below it that only warns.
const FULL_BUDGET: Duration = Duration::from_secs(2100);

struct CampaignConfig {
    deadline: Instant,
    /// No new scenario is started after this.
    scenario_deadline: Instant,
    /// A search still running stops here, incomplete.
    search_deadline: Instant,
    jobs: usize,
    trace_dir: PathBuf,
    scenarios: Vec<(String, Case, u32)>,
    /// Random rounds per worker after the scenarios; None: until the
    /// deadline.
    random_rounds: Option<usize>,
    /// Cases per random round.
    cases_per_round: u32,
    /// Stop every worker after this many failures.
    max_failures: usize,
    /// Whether an outcome is a failure.
    failure: fn(&Outcome) -> bool,
}

#[derive(Debug, Default)]
struct CampaignReport {
    runs: usize,
    random_cases: usize,
    signatures: BTreeMap<Signature, usize>,
    failures: Vec<PathBuf>,
    /// The first trace of each signature seen, for regression seeds.
    examples: BTreeMap<Signature, PathBuf>,
    /// Per search started: its index in the scenario list, name, runs,
    /// complete, elapsed.
    searches: Vec<(usize, String, usize, bool, Duration)>,
    /// The random cases by shape feature ([`shape`]), to tell which
    /// shapes find damage.
    shapes: BTreeMap<String, ShapeTally>,
}

/// Random cases of one shape feature: how many ran and their time, how
/// many showed a signature (accepted ones included) and how many failed
/// the campaign's rule, and the signatures.
#[derive(Debug, Default)]
struct ShapeTally {
    cases: usize,
    hits: usize,
    failures: usize,
    took: Duration,
    signatures: BTreeMap<Signature, usize>,
}

/// The shape features of a random case, one tally each: its deployment
/// shape ([`Shape`]) by store family (the joint key), then each on its
/// own: family, shape, client count, host plan, maintenance, crash, fault
/// count and each fault's class and kind, compact and command counts.
fn shape(case: &Case) -> Vec<String> {
    let commands: Vec<&Command> = case.clients.iter().flatten().collect();
    let compacts = commands.iter().filter(|c| ***c == Command::Compact).count();
    let shape = Shape::of(case).name();
    let mut out = vec![
        format!("joint={shape}/{}", family(case)),
        format!("family={}", family(case)),
        format!("shape={shape}"),
        format!("clients={}", case.clients.len()),
        format!("hosts={:?}", case.hosts),
        format!("maintenance={:?}", case.maintenance),
        format!("crash={}", case.crash),
        format!("faults={}", case.faults.len()),
        format!("compacts={compacts}"),
        format!("commands={}", commands.len()),
    ];
    let mut faults: Vec<String> = case
        .faults
        .iter()
        .map(|f| format!("fault={:?}-{:?}", f.class, f.kind))
        .collect();
    faults.sort();
    faults.dedup();
    out.extend(faults);
    out
}

fn tally_shape(report: &Mutex<CampaignReport>, o: &Outcome, failed: bool, took: Duration) {
    let mut r = lock(report);
    for key in shape(&o.trace.case) {
        let t = r.shapes.entry(key).or_default();
        t.cases += 1;
        t.took += took;
        if !o.signatures.is_empty() {
            t.hits += 1;
        }
        if failed {
            t.failures += 1;
        }
        for s in &o.signatures {
            *t.signatures.entry(*s).or_insert(0) += 1;
        }
    }
}

/// A scenario's family, for the report: the repository's mode, by the
/// store it runs on (see `sim_exhaustive::campaign_scenarios`; every
/// template is encrypted since 10-single-protocol step 2). "single": the
/// fallback store, a single-writer repository (step 7); "multi": the
/// conditional store and the store whose plain PUT replaces heads
/// (multi-writer; scenarios run on the conditional store, random cases on
/// both). 10-single-protocol step 10 named them (before: "plain",
/// "lockfree", "overwrite").
fn family(case: &Case) -> &'static str {
    match case.storage {
        StoreKind::Plain => "single",
        StoreKind::Conditional | StoreKind::ConditionalOverwrite => "multi",
        _ => "other",
    }
}

/// Per family: (completed, incomplete, not started).
type FamilyCounts = BTreeMap<&'static str, (usize, usize, usize)>;

fn family_counts(cfg: &CampaignConfig, r: &CampaignReport) -> FamilyCounts {
    let mut out = FamilyCounts::new();
    let mut started = vec![None; cfg.scenarios.len()];
    for (i, _, _, complete, _) in &r.searches {
        started[*i] = Some(*complete);
    }
    for ((_, case, _), s) in cfg.scenarios.iter().zip(started) {
        let e = out.entry(family(case)).or_default();
        match s {
            Some(true) => e.0 += 1,
            Some(false) => e.1 += 1,
            None => e.2 += 1,
        }
    }
    out
}

/// Shapes closed on a multi-writer repository: every head is created
/// put-if-absent, so no late or stalled head replaces another, and a
/// compact creates a head before it deletes an orphan pack, so a late
/// create cannot land on a free generation over deleted packs.
const CLOSED_ON_MULTI: [Signature; 4] = [
    Signature::LateHeadWrite,
    Signature::LateHeadThenCompact,
    Signature::LateHeadSegmentCollected,
    Signature::SingleWriterHeadRace,
];

/// The campaign's rule: damage no signature explains, or, on a
/// multi-writer repository, damage of a shape closed there.
fn unknown(o: &Outcome) -> bool {
    o.signatures.contains(&Signature::Unknown)
        || (family(&o.trace.case) == "multi"
            && CLOSED_ON_MULTI.iter().any(|s| o.signatures.contains(s)))
}

fn lock(r: &Mutex<CampaignReport>) -> MutexGuard<'_, CampaignReport> {
    r.lock().unwrap_or_else(PoisonError::into_inner)
}

fn current_path(dir: &Path, worker: usize) -> PathBuf {
    dir.join(format!("worker-{worker}.current"))
}

/// Write the case a worker is about to run, as a trace's first line.
fn write_current(dir: &Path, worker: usize, case: &Case) {
    let line = format!(
        "case: {}\n",
        serde_json::to_string(case).expect("case serializes")
    );
    std::fs::write(current_path(dir, worker), line).expect("write the current case");
}

/// Count `o` and keep the first trace of each of its signatures; if it is
/// a failure and `name` is given, write its trace and record it. Returns
/// whether it is a failure.
fn record(
    cfg: &CampaignConfig,
    report: &Mutex<CampaignReport>,
    o: &Outcome,
    name: Option<&str>,
) -> bool {
    let failed = (cfg.failure)(o);
    let mut r = lock(report);
    r.runs += 1;
    for s in &o.signatures {
        *r.signatures.entry(*s).or_insert(0) += 1;
        if !r.examples.contains_key(s)
            && let Ok(p) = o.trace.write_in(&cfg.trace_dir, &format!("example-{s:?}"))
        {
            r.examples.insert(*s, p);
        }
    }
    if failed && let Some(name) = name {
        let path = o
            .trace
            .write_in(&cfg.trace_dir, name)
            .expect("write a failing trace");
        r.failures.push(path);
    }
    failed
}

fn stop(cfg: &CampaignConfig, report: &Mutex<CampaignReport>) -> bool {
    Instant::now() >= cfg.deadline || lock(report).failures.len() >= cfg.max_failures
}

fn worker(cfg: &CampaignConfig, report: &Mutex<CampaignReport>, next: &AtomicUsize, j: usize) {
    let templates = Templates::new();
    loop {
        if stop(cfg, report) {
            return;
        }
        if Instant::now() >= cfg.scenario_deadline {
            break;
        }
        let pos = next.fetch_add(1, Ordering::Relaxed);
        let Some((name, base, k)) = cfg.scenarios.get(pos) else {
            break;
        };
        let mut n = 0usize;
        let e = explore_with(
            templates.get(base.template),
            base,
            Bound {
                preemptions: *k,
                max_runs: SEARCH_MAX_RUNS,
            },
            |c| write_current(&cfg.trace_dir, j, c),
            |o| {
                n += 1;
                record(cfg, report, o, Some(&format!("{name}-{n}")));
                if stop(cfg, report) || Instant::now() >= cfg.search_deadline {
                    Control::Stop
                } else {
                    Control::Continue
                }
            },
        );
        eprintln!(
            "campaign worker {j}: {name}: {} runs, complete {}, {} clean, {:?}",
            e.search.runs, e.search.complete, e.clean, e.elapsed
        );
        lock(report).searches.push((
            pos,
            name.clone(),
            e.search.runs,
            e.search.complete,
            e.elapsed,
        ));
    }
    let mut round = 0usize;
    while cfg.random_rounds.is_none_or(|n| round < n) && !stop(cfg, report) {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos() as u64);
        let seed = nanos ^ ((j as u64) << 56);
        eprintln!("campaign worker {j} round {round} seed {seed}");
        // After a round's first failure every run is a shrink rerun: it is
        // judged but not counted.
        let shrinking = Cell::new(false);
        let result = runner_with(cfg.cases_per_round, seed).run(&campaign_cases(), |case| {
            write_current(&cfg.trace_dir, j, &case);
            let start = Instant::now();
            let o = templates.run(&case);
            let took = start.elapsed();
            let failed = if shrinking.get() {
                (cfg.failure)(&o)
            } else {
                lock(report).random_cases += 1;
                // A failure is written once, for the shrunk case, below.
                let failed = record(cfg, report, &o, None);
                tally_shape(report, &o, failed, took);
                failed
            };
            if failed {
                shrinking.set(true);
                return Err(TestCaseError::fail("campaign failure"));
            }
            Ok(())
        });
        match result {
            Ok(()) => {}
            Err(TestError::Fail(reason, case)) => {
                let path = write_random_failure(
                    cfg,
                    &templates,
                    &case,
                    &reason.to_string(),
                    &format!("random-{seed}"),
                );
                eprintln!(
                    "campaign worker {j} round {round}: a random case failed ({reason}); trace in {}",
                    path.display()
                );
                lock(report).failures.push(path);
            }
            Err(e) => panic!("campaign worker {j}: {e}"),
        }
        round += 1;
    }
}

/// Panics on the product's own threads during the campaign.
static PRODUCT_THREAD_PANICS: AtomicUsize = AtomicUsize::new(0);

/// Whether a panic on a thread called `name` escapes its case's verdict. A
/// case runs on its campaign worker (unnamed) and on the simulator's run
/// threads (`sim-*`, re-raised by `Sim::join`): proptest fails the case on
/// either's panic. Every other thread is the product's (`session-cleanup`,
/// `session-refresh`, `vykar-upload-*`, ...), and the product ignores most
/// of their panics: a backup does not fail when its cleanup thread does.
fn escapes_the_verdict(name: Option<&str>) -> bool {
    name.is_some_and(|n| !n.starts_with("sim-"))
}

/// Count, from now on, every panic [`escapes_the_verdict`] in
/// [`PRODUCT_THREAD_PANICS`]; the campaign fails on one. The process's
/// panic hook is kept and still runs.
fn count_product_thread_panics() {
    let previous = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        if escapes_the_verdict(std::thread::current().name()) {
            PRODUCT_THREAD_PANICS.fetch_add(1, Ordering::SeqCst);
        }
        previous(info);
    }));
}

/// Run a random case that failed once more and write its trace as `name`.
/// `reason` is why it failed: proptest's message, the panic's for a case
/// that panicked. A failure the rerun does not repeat (a panic or a race of
/// real threads) is said in the trace, which would otherwise end clean.
fn write_random_failure(
    cfg: &CampaignConfig,
    templates: &Templates,
    case: &Case,
    reason: &str,
    name: &str,
) -> PathBuf {
    let mut o = templates.run(case);
    if !(cfg.failure)(&o) {
        o.trace.report = format!(
            "{}\nnot repeated: the campaign's run of this case failed ({reason}), this one did not\n",
            o.trace.report.trim_end()
        );
    }
    o.trace
        .write_in(&cfg.trace_dir, name)
        .expect("write a failing trace")
}

/// Run the campaign: `cfg.jobs` workers, each with its own template,
/// taking the next scenario from a shared counter until
/// `cfg.scenario_deadline` (or the list's end), then random rounds. A
/// worker that panics is a failure pointing at its `.current` case.
fn run_campaign(cfg: &CampaignConfig) -> CampaignReport {
    std::fs::create_dir_all(&cfg.trace_dir).expect("create the trace directory");
    let report = Mutex::new(CampaignReport::default());
    let next = AtomicUsize::new(0);
    std::thread::scope(|s| {
        for j in 0..cfg.jobs {
            let (report, next) = (&report, &next);
            s.spawn(move || {
                let r = std::panic::catch_unwind(AssertUnwindSafe(|| worker(cfg, report, next, j)));
                let current = current_path(&cfg.trace_dir, j);
                match r {
                    Ok(()) => {
                        let _ = std::fs::remove_file(&current);
                    }
                    Err(_) => {
                        eprintln!(
                            "campaign worker {j} panicked; its case is in {}",
                            current.display()
                        );
                        lock(report).failures.push(current);
                    }
                }
            });
        }
    });
    report.into_inner().unwrap_or_else(PoisonError::into_inner)
}

fn print_report(cfg: &CampaignConfig, r: &CampaignReport, elapsed: Duration) -> FamilyCounts {
    eprintln!(
        "campaign: {} runs ({} random cases) in {elapsed:?}",
        r.runs, r.random_cases
    );
    let mut searches: Vec<_> = r.searches.iter().collect();
    searches.sort_by_key(|s| s.0);
    for (_, name, runs, complete, took) in searches {
        eprintln!("  search {name}: {runs} runs, complete {complete}, {took:?}");
    }
    let counts = family_counts(cfg, r);
    for (family, (done, cut, unstarted)) in &counts {
        eprintln!(
            "  scenarios {family}: {done} completed, {cut} incomplete, {unstarted} not started"
        );
    }
    eprintln!("  signatures: {:?}", r.signatures);
    // Per shape feature: hits per 100k cases and per CPU-hour of case
    // time, so a cheap shape and an expensive one compare by yield.
    for (key, t) in &r.shapes {
        let micros = t.took.as_micros().max(1);
        eprintln!(
            "  random shape {key}: {} cases, {} us/case, {} with a signature \
             ({} per 100k, {} per CPU-hour), {} failing, {:?}",
            t.cases,
            micros / t.cases.max(1) as u128,
            t.hits,
            t.hits * 100_000 / t.cases.max(1),
            t.hits as u128 * 3_600_000_000 / micros,
            t.failures,
            t.signatures
        );
    }
    for (s, p) in &r.examples {
        eprintln!("  example {s:?}: {}", p.display());
    }
    for p in &r.failures {
        eprintln!("  failure: {}", p.display());
    }
    counts
}

#[test]
fn campaign() {
    let Some(secs) = std::env::var_os("VYKAR_SIM_CAMPAIGN_SECS") else {
        return;
    };
    let secs: u64 = secs
        .to_str()
        .and_then(|s| s.parse().ok())
        .expect("VYKAR_SIM_CAMPAIGN_SECS is a number of seconds");
    count_product_thread_panics();
    let jobs = std::env::var("VYKAR_SIM_JOBS")
        .ok()
        .map(|s| s.parse::<usize>().expect("VYKAR_SIM_JOBS is a number"))
        .unwrap_or_else(|| std::thread::available_parallelism().map_or(1, |n| n.get()))
        .max(1);
    let trace_dir = std::env::var_os("VYKAR_SIM_TRACE_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| std::env::temp_dir().join("vykar-sim"));
    let resume_file = std::env::var_os("VYKAR_SIM_RESUME_FILE").map(PathBuf::from);
    let resume = resume_file.as_deref().map(Resume::read).unwrap_or_default();
    eprintln!(
        "campaign: {secs} s, {jobs} workers, traces in {}, scenarios from {resume:?}",
        trace_dir.display()
    );
    let start = Instant::now();
    let budget = Duration::from_secs(secs);
    let cfg = CampaignConfig {
        deadline: start + budget,
        scenario_deadline: start + budget.mul_f64(SCENARIO_SHARE),
        search_deadline: start + budget.mul_f64(SCENARIO_SHARE + SEARCH_GRACE_SHARE),
        jobs,
        trace_dir: trace_dir.clone(),
        scenarios: campaign_scenarios_from(resume.narrow.as_deref(), resume.wide.as_deref()),
        random_rounds: None,
        cases_per_round: 256,
        max_failures: 50,
        failure: unknown,
    };
    // Beside the workers: the single-writer check's gate searches at the
    // campaign's bound (10-single-protocol step 7; they replace the marker
    // handshake's search of phase F part 10c, whose lock-mode backup no
    // binary runs any more).
    let (report, single_writer) = std::thread::scope(|s| {
        let single_writer = s.spawn(|| {
            [SingleWriterRival::Backup, SingleWriterRival::Compact].map(|rival| {
                let start = Instant::now();
                let (search, tally) = single_writer_search(
                    &Template::new(),
                    rival,
                    Bound {
                        preemptions: SINGLE_WRITER_CAMPAIGN_K,
                        max_runs: SEARCH_MAX_RUNS,
                    },
                );
                eprintln!(
                    "campaign: single-writer search ({rival:?}) K = {SINGLE_WRITER_CAMPAIGN_K}: \
                     {search:?} {tally:?} in {:?}",
                    start.elapsed()
                );
                (search, tally)
            })
        });
        let report = run_campaign(&cfg);
        (
            report,
            single_writer
                .join()
                .expect("the single-writer search panicked"),
        )
    });
    let counts = print_report(&cfg, &report, start.elapsed());
    // Written before the asserts: a failing run still moves the next one on.
    if let Some(path) = &resume_file {
        let next = Resume::next(&cfg, &report);
        let json = serde_json::to_vec_pretty(&next).expect("resume serializes");
        match std::fs::write(path, json) {
            Ok(()) => eprintln!("campaign: next start {next:?} in {}", path.display()),
            Err(e) => eprintln!("campaign: WARNING: could not write {}: {e}", path.display()),
        }
    }
    let unstarted: usize = counts.values().map(|c| c.2).sum();
    if unstarted > 0 {
        eprintln!(
            "campaign: WARNING: {unstarted} of {} scenarios were not started in {secs} s",
            cfg.scenarios.len()
        );
    }
    let coverage = coverage_gaps(&cfg, &report, &counts);
    for gap in &coverage {
        eprintln!("campaign: WARNING: {gap}");
    }
    for (search, tally) in &single_writer {
        assert!(
            search.complete,
            "a single-writer search did not complete: {search:?}"
        );
        assert_eq!(
            (
                tally.damaged,
                tally.double_generation,
                tally.concurrent_head_writes,
                tally.other_endings
            ),
            (0, 0, 0, 0),
            "a single-writer search: {tally:?}"
        );
    }
    let product_panics = PRODUCT_THREAD_PANICS.load(Ordering::SeqCst);
    assert_eq!(
        product_panics, 0,
        "{product_panics} panics on the product's own threads (their messages are in the log); \
         the cases they hit were judged without them"
    );
    assert!(
        report.failures.is_empty(),
        "{} failing cases; traces in {}",
        report.failures.len(),
        trace_dir.display()
    );
    assert!(
        report.random_cases > 0,
        "the campaign ran no random case in {secs} s"
    );
    assert!(
        budget < FULL_BUDGET || coverage.is_empty(),
        "the campaign's coverage in {secs} s: {coverage:?}"
    );
}

/// The campaign's random cases narrowed to the shape of its stale-session
/// unknowns (phase F part 10d fix round 3): time jumps, a gate-stepped
/// compact (one command made `Compact` when the case has none), a
/// multi-writer repository (the conditional store or the store whose plain
/// PUT overwrites), any hosts.
fn stale_session_cases() -> impl proptest::strategy::Strategy<Value = Case> {
    use proptest::prelude::*;
    (super::sim_explore::concurrent(), 0u8..2).prop_map(|(mut c, kind)| {
        if !c.clients.iter().flatten().any(|x| *x == Command::Compact)
            && let Some(last) = c.clients.last_mut().and_then(|x| x.last_mut())
        {
            *last = Command::Compact;
        }
        Case {
            advances: true,
            maintenance: Maintenance::Stepped,
            template: TemplateKind::Encrypted,
            storage: if kind == 0 {
                StoreKind::Conditional
            } else {
                StoreKind::ConditionalOverwrite
            },
            ..c
        }
    })
}

/// `VYKAR_SIM_FOCUS_CASES=<n>`: run about n cases of
/// [`stale_session_cases`] on all workers (`VYKAR_SIM_JOBS`), unshrunk,
/// and print the signatures seen; each case the campaign would fail is
/// written to `VYKAR_SIM_TRACE_DIR` and fails the run at the end. A no-op
/// otherwise.
#[test]
fn stale_session_search() {
    let Some(total) = std::env::var("VYKAR_SIM_FOCUS_CASES").ok().map(|s| {
        s.parse::<usize>()
            .expect("VYKAR_SIM_FOCUS_CASES is a number")
    }) else {
        return;
    };
    let jobs = std::env::var("VYKAR_SIM_JOBS")
        .ok()
        .map(|s| s.parse::<usize>().expect("VYKAR_SIM_JOBS is a number"))
        .unwrap_or_else(|| std::thread::available_parallelism().map_or(1, |n| n.get()))
        .max(1);
    let trace_dir = std::env::var_os("VYKAR_SIM_TRACE_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| std::env::temp_dir().join("vykar-sim"));
    std::fs::create_dir_all(&trace_dir).expect("create the trace directory");
    let base = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos() as u64);
    let per_round = 50usize;
    let rounds = total.div_ceil(per_round);
    let next = AtomicUsize::new(0);
    let report = Mutex::new(CampaignReport::default());
    let start = Instant::now();
    std::thread::scope(|s| {
        for j in 0..jobs {
            let (next, report, trace_dir) = (&next, &report, &trace_dir);
            s.spawn(move || {
                let templates = Templates::new();
                loop {
                    let round = next.fetch_add(1, Ordering::Relaxed);
                    if round >= rounds {
                        return;
                    }
                    let seed = base ^ (round as u64).rotate_left(40);
                    let n = Cell::new(0usize);
                    let result =
                        runner_with(per_round as u32, seed).run(&stale_session_cases(), |case| {
                            write_current(trace_dir, j, &case);
                            let o = templates.run(&case);
                            n.set(n.get() + 1);
                            let mut r = lock(report);
                            r.random_cases += 1;
                            for sig in &o.signatures {
                                *r.signatures.entry(*sig).or_insert(0) += 1;
                            }
                            if unknown(&o) {
                                let path = o
                                    .trace
                                    .write_in(trace_dir, &format!("focus-{seed}-{}", n.get()))
                                    .expect("write a failing trace");
                                eprintln!("stale_session_search: failure {}", path.display());
                                r.failures.push(path);
                            }
                            Ok(())
                        });
                    if let Err(e) = result {
                        panic!("stale_session_search worker {j}: {e}");
                    }
                    let _ = std::fs::remove_file(current_path(trace_dir, j));
                }
            });
        }
    });
    let r = lock(&report);
    eprintln!(
        "stale_session_search: {} cases on {jobs} workers in {:?}, base seed {base}",
        r.random_cases,
        start.elapsed()
    );
    eprintln!("stale_session_search: signatures {:?}", r.signatures);
    assert!(
        r.failures.is_empty(),
        "{} failing cases: {:?}",
        r.failures.len(),
        r.failures
    );
}

/// What the campaign failed to cover: a family with no completed scenario,
/// no completed K >= 2 search.
fn coverage_gaps(cfg: &CampaignConfig, r: &CampaignReport, counts: &FamilyCounts) -> Vec<String> {
    let mut gaps: Vec<String> = ["single", "multi"]
        .into_iter()
        .filter(|f| counts.get(f).is_none_or(|c| c.0 == 0))
        .map(|f| format!("no {f} scenario completed"))
        .collect();
    let wide_done = r.searches.iter().any(|(i, _, _, complete, _)| {
        let (_, case, k) = &cfg.scenarios[*i];
        *complete && *k >= 2 && Shape::of(case).concurrent()
    });
    if !wide_done {
        gaps.push("no K >= 2 search of concurrent clients completed".into());
    }
    gaps
}

/// The campaign's order reaches every family and a wider search early: the
/// first twenty scenarios hold a K = 1 scenario of each family and a
/// K >= 2 search of concurrent clients, and the first half of the list
/// holds at least a third of the K >= 2 searches.
#[test]
fn campaign_order_reaches_every_family_early() {
    assert_early_order(&campaign_scenarios());
}

/// [`campaign_order_reaches_every_family_early`]'s rules on `all`, a
/// campaign's list from any start.
fn assert_early_order(all: &[(String, Case, u32)]) {
    assert_eq!(all[0].0, CAMPAIGN_CANARY, "the canary leads");
    let head = &all[..20];
    for f in ["single", "multi"] {
        assert!(
            head.iter().any(|(_, c, k)| *k == 1 && family(c) == f),
            "no K = 1 {f} scenario among the first 20: {:?}",
            head.iter().map(|s| &s.0).collect::<Vec<_>>()
        );
    }
    assert!(
        head.iter()
            .any(|(_, c, k)| *k >= 2 && Shape::of(c).concurrent())
    );
    let wide = all.iter().filter(|(_, _, k)| *k >= 2).count();
    let early = all[..all.len() / 2]
        .iter()
        .filter(|(_, _, k)| *k >= 2)
        .count();
    assert!(
        early * 3 >= wide,
        "{early} of {wide} K >= 2 searches in the first half"
    );
}

/// Campaigns that each start only the first `per_run` scenarios of their
/// list (a budget cut short), resuming from the one before, start every
/// scenario within a few runs; every resumed list is the whole list
/// reordered and keeps the early-order rules.
#[test]
fn resumed_campaigns_cover_the_whole_list() {
    let all = campaign_scenarios();
    let names: BTreeSet<String> = all.iter().map(|s| s.0.clone()).collect();
    assert_eq!(names.len(), all.len(), "scenario names are unique");
    let per_run = 60;
    let mut resume = Resume::default();
    let mut seen: BTreeSet<String> = BTreeSet::new();
    let mut runs = 0;
    while seen.len() < names.len() {
        runs += 1;
        assert!(
            runs <= all.len().div_ceil(per_run - 2) + 3,
            "{} of {} scenarios started after {runs} runs",
            seen.len(),
            names.len()
        );
        let list = campaign_scenarios_from(resume.narrow.as_deref(), resume.wide.as_deref());
        let listed: BTreeSet<String> = list.iter().map(|s| s.0.clone()).collect();
        assert_eq!(listed, names, "a resumed list holds every scenario once");
        assert_eq!(list.len(), all.len());
        assert_early_order(&list);
        let started: BTreeSet<&str> = list[..per_run].iter().map(|s| s.0.as_str()).collect();
        seen.extend(started.iter().map(|s| s.to_string()));
        let (narrow, wide) = next_campaign_start(&list, &started);
        resume = Resume { narrow, wide };
    }
    // Every scenario started: both lists start over.
    let list = campaign_scenarios_from(resume.narrow.as_deref(), resume.wide.as_deref());
    let every: BTreeSet<&str> = list.iter().map(|s| s.0.as_str()).collect();
    assert_eq!(next_campaign_start(&list, &every), (None, None));
}

/// A resume file round-trips; a missing one, or one that does not parse,
/// starts over; an unknown name restarts that list only.
#[test]
fn resume_file_round_trips_and_starts_over_on_garbage() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("resume.json");
    assert_eq!(Resume::read(&path), Resume::default());
    std::fs::write(&path, b"not json").unwrap();
    assert_eq!(Resume::read(&path), Resume::default());
    let all = campaign_scenarios();
    let narrow = all.iter().filter(|s| s.2 == 1).nth(7).unwrap().0.clone();
    let r = Resume {
        narrow: Some(narrow.clone()),
        wide: Some("no-such-scenario".into()),
    };
    std::fs::write(&path, serde_json::to_vec(&r).unwrap()).unwrap();
    assert_eq!(Resume::read(&path), r);
    let list = campaign_scenarios_from(r.narrow.as_deref(), r.wide.as_deref());
    let first_narrow = list.iter().find(|s| s.2 == 1).unwrap();
    assert_eq!(first_narrow.0, narrow);
    let wide = |l: &[(String, Case, u32)]| -> Vec<String> {
        l.iter().filter(|s| s.2 >= 2).map(|s| s.0.clone()).collect()
    };
    assert_eq!(
        wide(&list),
        wide(&all),
        "an unknown name keeps the wide list"
    );
}

/// What the CI job uploads, checked locally: a campaign whose rule
/// fails on H3 writes the failing trace, and the trace replays to H3.
#[test]
fn campaign_writes_failing_traces() {
    let dir = tempfile::tempdir().unwrap();
    let h3 = Case {
        hosts: HostPlan::Distinct,
        clients: vec![vec![backup()], vec![backup()]],
        faults: vec![FaultSpec {
            client: 0,
            class: KeyClass::IndexHead,
            nth: 1,
            kind: FaultKind::Delay,
        }],
        crash: false,
        advances: false,
        choices: vec![],
        policy: Policy::Continue,
        skews: vec![],
        maintenance: Maintenance::Whole,
        storage: StoreKind::Plain,
        template: TemplateKind::Encrypted,
    };
    let deadline = Instant::now() + Duration::from_secs(600);
    let cfg = CampaignConfig {
        deadline,
        scenario_deadline: deadline,
        search_deadline: deadline,
        jobs: 1,
        trace_dir: dir.path().to_path_buf(),
        scenarios: vec![("h3".into(), h3, 1)],
        random_rounds: Some(0),
        cases_per_round: 1,
        max_failures: 1,
        failure: |o| o.signatures.contains(&Signature::LateHeadWrite),
    };
    let report = run_campaign(&cfg);
    assert_eq!(report.failures.len(), 1, "{report:?}");
    let path = &report.failures[0];
    let text = std::fs::read_to_string(path).unwrap();
    let case = case_from_trace(&text).unwrap();
    let o = run_case(&Template::new(), &case);
    assert!(
        o.signatures.contains(&Signature::LateHeadWrite),
        "{}",
        o.trace.render()
    );
    assert!(!current_path(dir.path(), 0).exists());
}

/// The CI job runs a full campaign: sim.yml's default length, both the
/// dispatch input's and the fallback of a push-triggered run, is at least
/// [`FULL_BUDGET`], so a coverage gap fails it rather than warning.
#[test]
fn the_ci_job_runs_a_full_budget() {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../.github/workflows/sim.yml"
    );
    let Ok(yml) = std::fs::read_to_string(path) else {
        // A source tree without the workflows (a packaged crate, a
        // filtered Nix source): nothing to check.
        eprintln!("note: {path} not readable, skipping");
        return;
    };
    let fallback: Vec<u64> = yml
        .lines()
        .filter_map(|l| {
            l.trim()
                .strip_prefix("SIM_SECONDS: ${{ inputs.seconds || '")?
                .strip_suffix("' }}")?
                .parse()
                .ok()
        })
        .collect();
    let input: Vec<u64> = yml
        .lines()
        .filter_map(|l| {
            l.trim()
                .strip_prefix("default: \"")?
                .strip_suffix('"')?
                .parse()
                .ok()
        })
        .collect();
    assert_eq!(
        fallback.len(),
        1,
        "sim.yml sets SIM_SECONDS: ${{{{ inputs.seconds || '<seconds>' }}}} once"
    );
    assert_eq!(
        input.len(),
        1,
        "sim.yml has one input with default: \"<seconds>\""
    );
    for secs in [fallback[0], input[0]] {
        assert!(
            Duration::from_secs(secs) >= FULL_BUDGET,
            "sim.yml runs {secs} s, below FULL_BUDGET {FULL_BUDGET:?}"
        );
    }
}

/// A random case whose failure the rerun does not repeat (here: a clean
/// case said to have panicked) says so in its trace, with the failure, and
/// the trace still replays.
#[test]
fn a_random_failure_the_rerun_does_not_repeat_is_said_in_its_trace() {
    let dir = tempfile::tempdir().unwrap();
    let case = Case {
        hosts: HostPlan::Distinct,
        clients: vec![vec![backup()]],
        faults: vec![],
        crash: false,
        advances: false,
        choices: vec![],
        policy: Policy::First,
        skews: vec![],
        maintenance: Maintenance::Whole,
        storage: StoreKind::Plain,
        template: TemplateKind::Encrypted,
    };
    let deadline = Instant::now() + Duration::from_secs(600);
    let cfg = CampaignConfig {
        deadline,
        scenario_deadline: deadline,
        search_deadline: deadline,
        jobs: 1,
        trace_dir: dir.path().to_path_buf(),
        scenarios: vec![],
        random_rounds: Some(0),
        cases_per_round: 1,
        max_failures: 1,
        failure: unknown,
    };
    let reason = "failed to join thread: Invalid argument (os error 22)";
    let templates = Templates::new();
    let path = write_random_failure(&cfg, &templates, &case, reason, "random-1");
    let text = std::fs::read_to_string(&path).unwrap();
    assert!(
        text.contains(&format!(
            "not repeated: the campaign's run of this case failed ({reason})"
        )),
        "{text}"
    );
    assert_eq!(case_from_trace(&text).unwrap(), case);
    // A failure the rerun repeats is written as it is.
    let cfg = CampaignConfig {
        failure: |_| true,
        ..cfg
    };
    let path = write_random_failure(&cfg, &templates, &case, reason, "random-2");
    let text = std::fs::read_to_string(&path).unwrap();
    assert!(!text.contains("not repeated"), "{text}");
}

/// The campaign counts a panic on the product's threads, not on the
/// threads whose panic already fails a case.
#[test]
fn product_thread_panics_escape_the_verdict() {
    assert!(escapes_the_verdict(Some("session-cleanup")));
    assert!(escapes_the_verdict(Some("session-refresh")));
    assert!(escapes_the_verdict(Some("vykar-upload-0")));
    assert!(!escapes_the_verdict(None));
    assert!(!escapes_the_verdict(Some("sim-a-3")));
}
