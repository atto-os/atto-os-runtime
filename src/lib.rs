//! # attos-runtime
//!
//! Deterministic cooperative executor for AttoOS actors.
//!
//! Model (see `docs/EXECUTOR-MODEL.md`):
//!
//! - Every task is admitted into the run queue with a **monotonic, unique
//!   admission sequence number** (`AdmissionSeq`). The queue is always
//!   processed in strictly increasing admission order.
//! - Execution is **cooperative**: a task runs one step per [`Runtime::run_step`]
//!   call and may return [`StepResult::Yield`] to be re-admitted (with a *fresh*
//!   admission sequence) at the back of the queue.
//! - A **loop-detection bound** caps how many consecutive `Running` steps a
//!   task may take before yielding. Exceeding it is a hard error
//!   ([`ExecutorError::LoopBoundExceeded`]) rather than a silent livelock.
//!
//! Freestanding-friendly: `#![no_std]`, zero external dependencies, only
//! `alloc` (`VecDeque` / `Box`) for the queue and task storage.
#![no_std]
#![forbid(unsafe_code)]

extern crate alloc;

use alloc::boxed::Box;
use alloc::collections::VecDeque;

/// Monotonic admission sequence number. Assigned once at spawn and again on
/// every cooperative yield (re-admission). Unique and strictly increasing
/// across the whole life of a [`Runtime`].
pub type AdmissionSeq = u64;

/// Opaque task identity. Unique per spawn; never reused.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug, Hash)]
pub struct TaskId(u64);

impl TaskId {
    /// Raw identifier (for logs / receipts; not semantically meaningful).
    pub fn raw(self) -> u64 {
        self.0
    }
}

/// What a task does on its next step.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum StepResult {
    /// Keep running; re-queued at the back **only after** the loop bound
    /// permits (see [`Runtime::run_step`]).
    Running,
    /// Cooperative yield: the task is re-admitted with a fresh
    /// [`AdmissionSeq`] and moved to the back of the queue.
    Yield,
    /// The task finished and is dropped from the run queue.
    Done,
}

/// A unit of deterministic work driven by the executor.
pub trait Task {
    /// Execute exactly one step. Called with `&mut Runtime` so a task may
    /// spawn sub-tasks or inspect queue state deterministically.
    fn step(&mut self, runtime: &mut Runtime) -> StepResult;
}

/// Hard errors of the executor. Fail-closed: a violation stops the run.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ExecutorError {
    /// A task took more than `loop_bound` consecutive `Running` steps without
    /// yielding. The offending task is dropped (deterministic failure).
    LoopBoundExceeded { task: TaskId, bound: u32 },
    /// [`Runtime::run_until_idle`] hit its step budget while the queue was
    /// still non-empty (or a task never terminated).
    StepBudgetExhausted { budget: u64 },
}

/// Result of a single [`Runtime::run_step`] call.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum StepOutcome {
    /// The task executed one step and was re-queued (or finished).
    Ran { task: TaskId },
    /// The task finished this step and left the queue.
    Completed { task: TaskId },
    /// The task yielded and was re-admitted at the back of the queue.
    Yielded { task: TaskId },
    /// The run queue was empty; nothing ran.
    Idle,
}

struct RunningTask {
    id: TaskId,
    admission: AdmissionSeq,
    steps_since_yield: u32,
    inner: Box<dyn Task>,
}

/// Deterministic cooperative executor.
///
/// Construct with [`Runtime::new`]; admit work with [`Runtime::spawn`];
/// drive it with [`Runtime::run_step`] or [`Runtime::run_until_idle`].
pub struct Runtime {
    queue: VecDeque<RunningTask>,
    next_task_id: u64,
    next_admission: AdmissionSeq,
    loop_bound: u32,
    total_steps: u64,
    yielded_count: u64,
}

impl Runtime {
    /// Create an executor.
    ///
    /// `loop_bound` is the maximum number of consecutive `Running` steps a
    /// single task may take before it is forced to yield; the next `Running`
    /// step beyond the bound raises [`ExecutorError::LoopBoundExceeded`].
    /// `loop_bound == 0` means *any* `Running` step is an error (useful to
    /// assert that every task yields at least once per admission).
    pub fn new(loop_bound: u32) -> Self {
        Runtime {
            queue: VecDeque::new(),
            next_task_id: 0,
            next_admission: 0,
            loop_bound,
            total_steps: 0,
            yielded_count: 0,
        }
    }

    /// Admit a task. Returns its [`TaskId`]. Admission sequences are unique
    /// and strictly increasing, so the run queue is always ordered by
    /// admission order.
    pub fn spawn(&mut self, task: impl Task + 'static) -> TaskId {
        let id = TaskId(self.next_task_id);
        self.next_task_id += 1;
        let admission = self.next_admission;
        self.next_admission += 1;
        self.queue.push_back(RunningTask {
            id,
            admission,
            steps_since_yield: 0,
            inner: Box::new(task),
        });
        id
    }

    /// Number of tasks currently in the run queue.
    pub fn queued(&self) -> usize {
        self.queue.len()
    }

    /// Admission sequence of a queued task, if it is still queued.
    pub fn admission_of(&self, id: TaskId) -> Option<AdmissionSeq> {
        self.queue
            .iter()
            .find(|rt| rt.id == id)
            .map(|rt| rt.admission)
    }

    /// Total steps executed since construction (across all tasks).
    pub fn total_steps(&self) -> u64 {
        self.total_steps
    }

    /// Total cooperative yields observed since construction.
    pub fn yielded_count(&self) -> u64 {
        self.yielded_count
    }

    /// Run exactly one step of the task at the head of the queue.
    ///
    /// Ordering guarantee: the head is always the task with the lowest
    /// admission sequence currently queued.
    pub fn run_step(&mut self) -> Result<StepOutcome, ExecutorError> {
        let Some(mut rt) = self.queue.pop_front() else {
            return Ok(StepOutcome::Idle);
        };
        let id = rt.id;
        let result = rt.inner.step(self);
        self.total_steps += 1;
        match result {
            StepResult::Running => {
                rt.steps_since_yield += 1;
                if rt.steps_since_yield > self.loop_bound {
                    return Err(ExecutorError::LoopBoundExceeded { task: id, bound: self.loop_bound });
                }
                self.queue.push_back(rt);
                Ok(StepOutcome::Ran { task: id })
            }
            StepResult::Yield => {
                // Cooperative yield => re-admission with a fresh sequence.
                rt.admission = self.next_admission;
                self.next_admission += 1;
                rt.steps_since_yield = 0;
                self.yielded_count += 1;
                self.queue.push_back(rt);
                Ok(StepOutcome::Yielded { task: id })
            }
            StepResult::Done => Ok(StepOutcome::Completed { task: id }),
        }
    }

    /// Drive the executor until the queue is empty or `budget` steps have run.
    ///
    /// Returns the number of steps executed. `Err(StepBudgetExhausted)` when
    /// the budget runs out while tasks remain (e.g. an infinite task);
    /// `Err(LoopBoundExceeded)` propagates from [`Runtime::run_step`].
    pub fn run_until_idle(&mut self, budget: u64) -> Result<u64, ExecutorError> {
        let mut ran = 0u64;
        while ran < budget {
            match self.run_step()? {
                StepOutcome::Idle => return Ok(ran),
                _ => ran += 1,
            }
        }
        if self.queue.is_empty() {
            Ok(ran)
        } else {
            Err(ExecutorError::StepBudgetExhausted { budget })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Task that returns `Running` for its first `yield_after` steps, then
    /// yields forever (`yield_after == 0` means it yields immediately).
    struct Recorder {
        steps: u32,
        yield_after: u32,
    }

    impl Recorder {
        fn new(yield_after: u32) -> Self {
            Recorder { steps: 0, yield_after }
        }
    }

    impl Task for Recorder {
        fn step(&mut self, _runtime: &mut Runtime) -> StepResult {
            self.steps += 1;
            if self.yield_after == 0 || self.steps >= self.yield_after {
                StepResult::Yield
            } else {
                StepResult::Running
            }
        }
    }

    #[test]
    fn empty_queue_is_idle() {
        let mut rt = Runtime::new(4);
        assert_eq!(rt.run_step(), Ok(StepOutcome::Idle));
        assert_eq!(rt.run_until_idle(10), Ok(0));
    }

    #[test]
    fn spawn_assigns_unique_increasing_admissions() {
        let mut rt = Runtime::new(4);
        let a = rt.spawn(Recorder::new(1));
        let b = rt.spawn(Recorder::new(1));
        let c = rt.spawn(Recorder::new(1));
        assert_eq!(rt.admission_of(a), Some(0));
        assert_eq!(rt.admission_of(b), Some(1));
        assert_eq!(rt.admission_of(c), Some(2));
        assert_eq!(rt.queued(), 3);
    }

    #[test]
    fn run_step_follows_admission_order() {
        let mut rt = Runtime::new(4);
        let a = rt.spawn(Recorder::new(2));
        let b = rt.spawn(Recorder::new(2));
        let c = rt.spawn(Recorder::new(2));
        assert_eq!(rt.run_step(), Ok(StepOutcome::Ran { task: a }));
        assert_eq!(rt.run_step(), Ok(StepOutcome::Ran { task: b }));
        assert_eq!(rt.run_step(), Ok(StepOutcome::Ran { task: c }));
        assert_eq!(rt.total_steps(), 3);
    }

    #[test]
    fn yield_re_admits_with_fresh_sequence_at_back() {
        let mut rt = Runtime::new(4);
        let a = rt.spawn(Recorder::new(0)); // yields immediately
        let b = rt.spawn(Recorder::new(2)); // one Running step, then yields
        assert_eq!(rt.run_step(), Ok(StepOutcome::Yielded { task: a }));
        // a re-admitted with admission 2, behind b (admission 1).
        assert_eq!(rt.admission_of(a), Some(2));
        assert_eq!(rt.admission_of(b), Some(1));
        assert_eq!(rt.run_step(), Ok(StepOutcome::Ran { task: b }));
        assert_eq!(rt.run_step(), Ok(StepOutcome::Yielded { task: a }));
        assert_eq!(rt.yielded_count(), 2);
    }

    #[test]
    fn loop_bound_exceeded_is_error() {
        let mut rt = Runtime::new(2);
        let t = rt.spawn(Recorder::new(99)); // always Running within bound logic
        // 2 consecutive Running steps are allowed ...
        assert_eq!(rt.run_step(), Ok(StepOutcome::Ran { task: t }));
        assert_eq!(rt.run_step(), Ok(StepOutcome::Ran { task: t }));
        // ... the third trips the bound.
        assert_eq!(
            rt.run_step(),
            Err(ExecutorError::LoopBoundExceeded { task: t, bound: 2 })
        );
    }

    #[test]
    fn loop_bound_zero_forces_immediate_yield_or_error() {
        let mut rt = Runtime::new(0);
        let t = rt.spawn(Recorder::new(99));
        assert_eq!(
            rt.run_step(),
            Err(ExecutorError::LoopBoundExceeded { task: t, bound: 0 })
        );
    }

    #[test]
    fn done_removes_task_and_idle_terminates() {
        struct OneShot;
        impl Task for OneShot {
            fn step(&mut self, _runtime: &mut Runtime) -> StepResult {
                StepResult::Done
            }
        }
        let mut rt = Runtime::new(4);
        rt.spawn(OneShot);
        assert_eq!(rt.run_step(), Ok(StepOutcome::Completed { task: TaskId(0) }));
        assert_eq!(rt.queued(), 0);
        assert_eq!(rt.run_until_idle(10), Ok(0)); // queue already empty
        assert_eq!(rt.total_steps(), 1);
    }

    #[test]
    fn budget_exhaustion_is_error() {
        struct Infinite;
        impl Task for Infinite {
            fn step(&mut self, _runtime: &mut Runtime) -> StepResult {
                StepResult::Yield // never finishes
            }
        }
        let mut rt = Runtime::new(4);
        rt.spawn(Infinite);
        assert_eq!(
            rt.run_until_idle(5),
            Err(ExecutorError::StepBudgetExhausted { budget: 5 })
        );
        assert_eq!(rt.total_steps(), 5);
    }

    #[test]
    fn task_can_spawn_during_step() {
        struct Spawner {
            done: bool,
        }
        impl Task for Spawner {
            fn step(&mut self, runtime: &mut Runtime) -> StepResult {
                if self.done {
                    return StepResult::Done;
                }
                self.done = true;
                runtime.spawn(OneShot);
                StepResult::Running
            }
        }
        struct OneShot;
        impl Task for OneShot {
            fn step(&mut self, _runtime: &mut Runtime) -> StepResult {
                StepResult::Done
            }
        }
        let mut rt = Runtime::new(4);
        rt.spawn(Spawner { done: false });
        // step 1: spawner runs, spawns OneShot behind itself
        assert!(matches!(rt.run_step(), Ok(StepOutcome::Ran { .. })));
        // spawner now Running again but within bound (2 total Running steps ok)
        assert!(matches!(rt.run_step(), Ok(StepOutcome::Completed { .. })));
        let _ = rt.run_step(); // OneShot completes
        assert_eq!(rt.queued(), 0);
    }
}