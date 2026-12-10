//! Standalone checker over production transitions. Build with run_iteration13_mechanical.sh.
#[path = "../../crates/relay-core/src/request_deadline/gate.rs"]
mod gate;
#[path = "../../crates/relay-core/src/events/replay_gate.rs"]
mod replay_gate;

use gate::{AtomicState, Timeout};
use std::cell::Cell;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering::SeqCst};
use std::sync::mpsc::{self, Receiver, Sender};
use std::thread;
use std::time::Instant;

const WORKERS: usize = 2;
const CANCEL: usize = WORKERS;
const EXPIRE: usize = WORKERS + 1;
const MAX_STEPS: usize = 24;

#[derive(Clone, Copy)]
enum Effect {
    Load,
    Clock(bool),
    Compare { won: bool, spurious: bool },
    Cancel,
}

enum Report {
    Ready,
    Applied(Effect),
    Done(Result<(), Timeout>),
}

struct Actor<'a> {
    id: usize,
    permit: Receiver<()>,
    reports: Sender<(usize, Report)>,
    state: &'a AtomicU8,
    clock: &'a AtomicBool,
    inject_spurious: Cell<bool>,
    skip_comparison: bool,
}

impl Actor<'_> {
    fn step<T>(&self, action: impl FnOnce() -> (T, Effect)) -> T {
        self.reports.send((self.id, Report::Ready)).unwrap();
        self.permit.recv().unwrap();
        let (result, effect) = action();
        self.reports
            .send((self.id, Report::Applied(effect)))
            .unwrap();
        result
    }

    fn clock_live(&self) -> bool {
        self.step(|| {
            let live = self.clock.load(SeqCst);
            (live, Effect::Clock(live))
        })
    }
}

impl AtomicState for Actor<'_> {
    fn load_state(&self) -> u8 {
        self.step(|| (self.state.load_state(), Effect::Load))
    }

    fn compare_state(&self, current: u8, next: u8) -> Result<u8, u8> {
        self.step(|| {
            // A strong comparison makes replay deterministic. The selected
            // worker may also fail spuriously on its first matching compare.
            let observed = self.state.load_state();
            let spurious = observed == current && self.inject_spurious.replace(false);
            let result = if spurious {
                Err(observed)
            } else if self.skip_comparison {
                self.state.store(next, SeqCst);
                Ok(current)
            } else {
                self.state.compare_exchange(current, next, SeqCst, SeqCst)
            };
            (
                result,
                Effect::Compare {
                    won: result.is_ok(),
                    spurious,
                },
            )
        })
    }

    fn set_cancelled(&self) -> u8 {
        self.step(|| (self.state.set_cancelled(), Effect::Cancel))
    }
}

#[derive(Default)]
struct Coverage {
    schedules: usize,
    transitions: usize,
    maximum_depth: usize,
    retries: usize,
    spurious_retries: usize,
    clock_expired_admissions: usize,
    two_worker_admissions: usize,
    cancel_before_write: usize,
    cancel_after_write: usize,
}

fn trace(
    prefix: &[usize],
    spurious_actor: Option<usize>,
    skip_comparison: bool,
    branches: &mut Vec<Vec<usize>>,
    coverage: &mut Coverage,
) {
    let state = AtomicU8::new(0);
    let clock = AtomicBool::new(true);
    thread::scope(|scope| {
        let (reports, mailbox) = mpsc::channel();
        let mut permits = Vec::new();
        for id in 0..=CANCEL {
            let (send, permit) = mpsc::channel();
            permits.push(send);
            let actor = Actor {
                id,
                permit,
                reports: reports.clone(),
                state: &state,
                clock: &clock,
                inject_spurious: Cell::new(Some(id) == spurious_actor),
                skip_comparison,
            };
            scope.spawn(move || {
                let result = if id == CANCEL {
                    Err(gate::cancel(&actor))
                } else {
                    gate::begin_write(&actor, || actor.clock_live())
                };
                actor.reports.send((id, Report::Done(result))).unwrap();
            });
        }
        drop(reports);
        let mut ready = [false; EXPIRE + 1];
        for _ in 0..=CANCEL {
            let (actor, report) = mailbox.recv().unwrap();
            assert!(matches!(report, Report::Ready));
            ready[actor] = true;
        }
        ready[EXPIRE] = true;

        let mut live_samples = [None; WORKERS];
        let mut admitted = [false; WORKERS];
        let mut outcomes = [None; EXPIRE];
        let mut cancelled = false;
        let mut schedule = Vec::new();
        while let Some(first) = ready.iter().position(|ready| *ready) {
            assert!(
                schedule.len() < MAX_STEPS,
                "schedule exceeded bound: {schedule:?}"
            );
            let id = if let Some(&next) = prefix.get(schedule.len()) {
                assert!(ready[next], "invalid replay prefix {prefix:?}");
                next
            } else {
                for (alternative, &runnable) in ready.iter().enumerate().skip(first + 1) {
                    if runnable {
                        let mut fork = schedule.clone();
                        fork.push(alternative);
                        branches.push(fork);
                    }
                }
                first
            };
            schedule.push(id);
            ready[id] = false;
            if id == EXPIRE {
                clock.store(false, SeqCst);
                continue;
            }

            permits[id].send(()).unwrap();
            let (actor, report) = mailbox.recv().unwrap();
            assert_eq!(actor, id);
            let Report::Applied(effect) = report else {
                panic!("actor did not apply the scheduled action");
            };
            match effect {
                Effect::Load => {}
                Effect::Clock(live) => {
                    assert!(live_samples[id].replace(live).is_none());
                }
                Effect::Compare { won, spurious } => {
                    assert_eq!(
                        live_samples[id].take(),
                        Some(true),
                        "comparison reused a clock sample: {schedule:?}"
                    );
                    if won {
                        assert!(
                            !cancelled && !admitted[id],
                            "admission violated prior cancellation or deadline sample: {schedule:?}"
                        );
                        admitted[id] = true;
                        if !clock.load(SeqCst) {
                            coverage.clock_expired_admissions += 1;
                        }
                    } else {
                        coverage.retries += 1;
                        coverage.spurious_retries += usize::from(spurious);
                    }
                }
                Effect::Cancel => {
                    // Oracle derives the classification from the independent
                    // history of successful comparisons, never from gate bits.
                    outcomes[id] = Some(if admitted.iter().any(|admitted| *admitted) {
                        Timeout::AfterWrite
                    } else {
                        Timeout::BeforeWrite
                    });
                    if id == CANCEL {
                        match outcomes[id].unwrap() {
                            Timeout::BeforeWrite => coverage.cancel_before_write += 1,
                            Timeout::AfterWrite => coverage.cancel_after_write += 1,
                        }
                    }
                    cancelled = true;
                }
            }
            let (actor, report) = mailbox.recv().unwrap();
            assert_eq!(actor, id);
            match report {
                Report::Ready => ready[id] = true,
                Report::Done(result) => {
                    let expected = if id < WORKERS && admitted[id] {
                        Ok(())
                    } else {
                        Err(outcomes[id].expect("failed admission must classify the cancellation"))
                    };
                    assert_eq!(result, expected, "wrong outcome in {schedule:?}");
                }
                _ => panic!("another operation ran before being scheduled"),
            }
        }
        assert!(cancelled);
        assert!(gate::begin_write(&state, || true).is_err());
        coverage.schedules += 1;
        coverage.transitions += schedule.len();
        coverage.maximum_depth = coverage.maximum_depth.max(schedule.len());
        coverage.two_worker_admissions +=
            usize::from(admitted.into_iter().all(|admitted| admitted));
    });
}

fn check_replay() -> usize {
    let signed = [i64::MIN, -2, -1, 0, 1, 2, i64::MAX - 1, i64::MAX];
    let unsigned = [0_u64, 1, 2, i64::MAX as u64, i64::MAX as u64 + 1, u64::MAX];
    let after = std::iter::once(None)
        .chain(signed.into_iter().flat_map(|sequence| {
            [false, true].map(|match_identity| Some((sequence, match_identity)))
        }))
        .collect::<Vec<_>>();
    let oracle = |floor: i128, head: i128, after: Option<(i64, bool)>| {
        if let Some((position, identity)) = after {
            if !identity || i128::from(position) < floor || i128::from(position) > head {
                return None;
            }
            Some(i128::from(position))
        } else if floor == 0 {
            Some(0)
        } else {
            None
        }
    };
    let mut cases = 0;
    for floor in signed {
        for head in signed {
            for &after in &after {
                assert_eq!(
                    replay_gate::start(after, floor, head).map(i128::from),
                    oracle(i128::from(floor), i128::from(head), after),
                );
                cases += 1;
            }
        }
    }
    for floor in unsigned {
        for head in unsigned {
            for &after in &after {
                assert_eq!(
                    replay_gate::start(after, floor, head).map(i128::from),
                    oracle(i128::from(floor), i128::from(head), after),
                );
                cases += 1;
            }
        }
    }
    cases
}

fn main() {
    let started = Instant::now();
    // Exercise the ordinary load-only gate through its before-write error.
    assert_eq!(
        gate::check(&AtomicU8::new(0), || false),
        Err(Timeout::BeforeWrite)
    );
    let mut coverage = Coverage::default();
    if std::env::args().any(|arg| arg == "--negative-control") {
        // Force worker 0 to load and sample time. Cancellation then precedes
        // the intentionally broken write that ignores the expected state.
        trace(
            &[0, 0, CANCEL, 0],
            None,
            true,
            &mut Vec::new(),
            &mut coverage,
        );
        return;
    }
    for spurious_actor in [None, Some(0), Some(1)] {
        let mut branches = vec![Vec::new()];
        while let Some(prefix) = branches.pop() {
            trace(&prefix, spurious_actor, false, &mut branches, &mut coverage);
        }
    }
    assert!(coverage.cancel_before_write > 0);
    assert!(coverage.cancel_after_write > 0);
    assert!(coverage.spurious_retries > 0);
    assert!(coverage.retries > coverage.spurious_retries);
    assert!(coverage.two_worker_admissions > 0);
    let replay_cases = check_replay();
    println!(
        concat!(
            "{{\"result\":\"pass\",\"deadline_schedules\":{},\"scheduled_steps\":{},",
            "\"maximum_depth\":{},\"comparison_retries\":{},\"injected_spurious_retries\":{},",
            "\"two_worker_admissions\":{},\"cancel_before_write\":{},\"cancel_after_write\":{},",
            "\"admission_sampled_before_but_applied_after_expiry\":{},",
            "\"cursor_cases\":{},\"runtime_ms\":{}}}"
        ),
        coverage.schedules,
        coverage.transitions,
        coverage.maximum_depth,
        coverage.retries,
        coverage.spurious_retries,
        coverage.two_worker_admissions,
        coverage.cancel_before_write,
        coverage.cancel_after_write,
        coverage.clock_expired_admissions,
        replay_cases,
        started.elapsed().as_millis(),
    );
}
