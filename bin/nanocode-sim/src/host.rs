use std::{
    cell::RefCell,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use nanocode_platform::{Host, HostFuture, Lent};
use nanocode_sync::Slot;

use crate::{executor::Clock, rng::Rng};

pub const SIMULATED_START_UNIX_SECS: u64 = 1_794_441_600;
pub const SIMULATED_BUILD: &str = "nanocode-sim";

static EXECUTABLE_BUILD: AtomicBool = AtomicBool::new(false);
static REAL_OUTSIDE_SEEDS: AtomicBool = AtomicBool::new(false);
static REAL_DRAWS: AtomicU64 = AtomicU64::new(0);

/// Lets a thread that runs no seed use the real clock, timers and tasks, for a measurement that
/// reaches a real server (the memory report's Postgres log). Off by default, when the host refuses
/// any use outside a seed.
pub fn real_outside_seeds() {
    REAL_OUTSIDE_SEEDS.store(true, Ordering::SeqCst);
}

fn outside() -> bool {
    REAL_OUTSIDE_SEEDS.load(Ordering::Acquire) && CURRENT.with_borrow(Option::is_none)
}

pub fn build_from_executable(read: bool) {
    EXECUTABLE_BUILD.store(read, Ordering::SeqCst);
    assert_eq!(
        EXECUTABLE_BUILD.load(Ordering::SeqCst),
        read,
        "the host reads the build from where it was told"
    );
}

struct Simulation {
    clock: Arc<Clock>,
    random: Rng,
    spawned: Vec<(HostFuture, String)>,
    started: Instant,
    stamps: &'static AtomicU64,
}

type Shared = Arc<Slot<Simulation>>;

thread_local! {
    // Shared so a thread that works for this one while it waits (the native Python
    // interpreter's) reads the same clock and draws from the same stream; the two never run at once.
    static CURRENT: RefCell<Option<Shared>> = const { RefCell::new(None) };
}

fn with<R>(use_simulation: impl FnOnce(&mut Simulation) -> R) -> R {
    CURRENT.with_borrow(|current| {
        let shared = current
            .as_ref()
            .expect("the platform host is used only inside a simulated seed");
        within(shared, use_simulation)
    })
}

fn within<R>(shared: &Shared, use_simulation: impl FnOnce(&mut Simulation) -> R) -> R {
    let mut simulation = shared
        .take()
        .expect("a lending thread and the one it lends to never use the simulation at once");
    let result = use_simulation(&mut simulation);
    assert!(
        shared.put(simulation).is_none(),
        "the simulation has one home"
    );
    result
}

/// Gives the borrowing thread back the simulation it had before it took on a lent one.
struct Restore(Option<Shared>);

impl Drop for Restore {
    fn drop(&mut self) {
        let kept = self.0.take();
        CURRENT.with_borrow_mut(|current| *current = kept);
    }
}

struct SimulatedHost;

static HOST: SimulatedHost = SimulatedHost;

thread_local! {
    // Each worker thread of --jobs runs its own seeds, so the UUID stamps and the pass flag are
    // per thread. The stamps are leaked once per thread because Host hands out a reference.
    static UUID_STAMPS: &'static AtomicU64 = Box::leak(Box::new(AtomicU64::new(0)));
    static SECOND_PASS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

pub fn second_pass<R>(run: impl FnOnce() -> R) -> R {
    SECOND_PASS.set(true);
    let result = run();
    SECOND_PASS.set(false);
    result
}

fn origin() -> Instant {
    let now = Instant::now();
    let span = Duration::from_secs(SIMULATED_START_UNIX_SECS);
    if SECOND_PASS.get() {
        now.checked_sub(span).expect(
            "the second pass's origin lies as far before the real clock as the simulated epoch",
        )
    } else {
        now.checked_add(span).expect(
            "the first pass's origin lies as far after the real clock as the simulated epoch",
        )
    }
}

impl Host for SimulatedHost {
    fn now(&self) -> Instant {
        if outside() {
            return Instant::now();
        }
        with(|simulation| simulation.started + Duration::from_nanos(simulation.clock.now_ns()))
    }

    fn system_time(&self) -> SystemTime {
        if outside() {
            return SystemTime::now();
        }
        let now_ns = with(|simulation| simulation.clock.now_ns());
        UNIX_EPOCH + Duration::from_secs(SIMULATED_START_UNIX_SECS) + Duration::from_nanos(now_ns)
    }

    fn sleep(&self, duration: Duration) -> HostFuture {
        if outside() {
            return Box::pin(nanocode_executor::sleep(duration));
        }
        with(|simulation| Box::pin(simulation.clock.sleep(duration)))
    }

    fn fill_random(&self, bytes: &mut [u8]) -> std::io::Result<()> {
        if outside() {
            let mut rng = Rng::derive(
                REAL_DRAWS.fetch_add(1, Ordering::AcqRel),
                "real-outside-seeds",
            );
            for chunk in bytes.chunks_mut(size_of::<u64>()) {
                let drawn = rng.draw().to_le_bytes();
                chunk.copy_from_slice(&drawn[..chunk.len()]);
            }
            return Ok(());
        }
        with(|simulation| {
            for chunk in bytes.chunks_mut(size_of::<u64>()) {
                let drawn = simulation.random.draw().to_le_bytes();
                chunk.copy_from_slice(&drawn[..chunk.len()]);
            }
        });
        Ok(())
    }

    fn build(&self) -> Option<String> {
        if EXECUTABLE_BUILD.load(Ordering::SeqCst) {
            return nanocode_platform::executable_build();
        }
        Some(SIMULATED_BUILD.to_owned())
    }

    fn uuid_stamps(&self) -> Option<&AtomicU64> {
        if outside() {
            return None;
        }
        Some(with(|simulation| simulation.stamps))
    }

    fn lend(&self) -> Option<Lent> {
        let simulation = CURRENT.with_borrow(Option::clone)?;
        Some(Lent::new(move || {
            let kept = CURRENT.with_borrow_mut(|current| current.replace(simulation));
            Box::new(Restore(kept))
        }))
    }

    fn drives_blocking(&self) -> bool {
        CURRENT.with_borrow(Option::is_some)
    }

    fn spawn(&self, future: HostFuture) {
        if outside() {
            drop(nanocode_executor::spawn(future));
            return;
        }
        let site = if std::env::var_os("NANOCODE_SIM_POLLS").is_some() {
            let trace = std::backtrace::Backtrace::force_capture().to_string();
            if std::env::var_os("NANOCODE_SIM_RAW").is_some() {
                eprintln!("{trace}");
            }
            trace
                .lines()
                .filter(|line| line.contains("/crates/") && !line.contains("platform/src"))
                .map(|line| line.rsplit("/crates/").next().unwrap_or(line))
                .take(4)
                .map(str::trim)
                .collect::<Vec<_>>()
                .join(" < ")
        } else {
            String::new()
        };
        with(|simulation| simulation.spawned.push((future, site)));
    }
}

pub fn install() -> std::io::Result<()> {
    nanocode_platform::install(&HOST)
}

pub fn enter(seed: u64, clock: &Arc<Clock>) {
    let stamps = UUID_STAMPS.with(|stamps| *stamps);
    stamps.store(0, std::sync::atomic::Ordering::Relaxed);
    CURRENT.with_borrow_mut(|current| {
        *current = Some(Arc::new(Slot::new(Some(Simulation {
            clock: Arc::clone(clock),
            random: Rng::derive(seed, "host"),
            spawned: Vec::new(),
            started: origin(),
            stamps,
        }))));
    });
}

pub fn entered<R>(seed: u64, clock: &Arc<Clock>, run: impl FnOnce() -> R) -> R {
    let kept = Restore(CURRENT.with_borrow_mut(Option::take));
    enter(seed, clock);
    let ran = run();
    drop(kept);
    ran
}

pub fn spawned() -> Vec<(HostFuture, String)> {
    CURRENT.with_borrow(|current| {
        current
            .as_ref()
            .map(|shared| within(shared, |simulation| std::mem::take(&mut simulation.spawned)))
            .unwrap_or_default()
    })
}
