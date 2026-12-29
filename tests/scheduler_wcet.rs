//! Integration: runtime executor steps against attos-scheduler's
//! WCET model.
//!
//! A scheduler `Task`'s `wcet` is its worst-case execution time in
//! ticks. A runtime task that runs exactly `wcet` steps and yields
//! at least once per `loop_bound` steps must complete in exactly
//! `wcet` steps — matching `response_time` for a single task —
//! while a task that never yields past the loop bound is rejected.

use attos_runtime::{
    ExecutorError, Runtime, StepOutcome, StepResult, Task,
};
use attos_scheduler::{response_time, Task as SchedTask};

struct WcetTask {
    remaining: u64,
    yield_every: u32,
    steps: u32,
}

impl Task for WcetTask {
    fn step(&mut self, _runtime: &mut Runtime) -> StepResult {
        self.steps += 1;
        self.remaining -= 1;
        if self.remaining == 0 {
            return StepResult::Done;
        }
        if self.yield_every > 0 && self.steps % self.yield_every == 0 {
            StepResult::Yield
        } else {
            StepResult::Running
        }
    }
}

#[test]
fn yielding_task_completes_in_exactly_its_wcet() {
    let sched = SchedTask::rms(5, 10);
    let mut rt = Runtime::new(2);
    rt.spawn(WcetTask {
        remaining: sched.wcet,
        yield_every: 2,
        steps: 0,
    });
    assert_eq!(rt.run_until_idle(100), Ok(5));
    assert_eq!(rt.total_steps(), sched.wcet);
    assert_eq!(rt.queued(), 0);
    assert_eq!(response_time(&[sched], 0), Some(sched.wcet));
}

#[test]
fn non_yielding_task_past_loop_bound_is_rejected() {
    let mut rt = Runtime::new(2);
    let id = rt.spawn(WcetTask {
        remaining: 99, // never finishes: every step is Running
        yield_every: 0,
        steps: 0,
    });
    assert_eq!(rt.run_step(), Ok(StepOutcome::Ran { task: id }));
    assert_eq!(rt.run_step(), Ok(StepOutcome::Ran { task: id }));
    assert_eq!(
        rt.run_step(),
        Err(ExecutorError::LoopBoundExceeded { task: id, bound: 2 })
    );
}

#[test]
fn two_tasks_each_complete_in_their_wcet() {
    let tasks = [SchedTask::rms(2, 10), SchedTask::rms(3, 20)];
    let mut rt = Runtime::new(1);
    for task in &tasks {
        rt.spawn(WcetTask {
            remaining: task.wcet,
            yield_every: 1,
            steps: 0,
        });
    }
    assert_eq!(rt.run_until_idle(100), Ok(5));
    assert_eq!(rt.total_steps(), 5);
    // Executor steps are per-task WCETs; response time additionally
    // counts interference from higher-priority tasks.
    assert_eq!(response_time(&tasks, 0), Some(2));
    assert_eq!(response_time(&tasks, 1), Some(5));
    assert!(response_time(&tasks, 1).unwrap() <= tasks[1].deadline);
}
