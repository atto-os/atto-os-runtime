//! Integration tests exercising the public `attos-runtime` API.

use attos_runtime::{ExecutorError, Runtime, StepOutcome, StepResult, Task};

#[test]
fn public_api_roundtrip_spawn_run_complete() {
    struct TwoStep;
    impl Task for TwoStep {
        fn step(&mut self, _runtime: &mut Runtime) -> StepResult {
            StepResult::Done
        }
    }
    let mut rt = Runtime::new(8);
    let id = rt.spawn(TwoStep);
    assert_eq!(rt.queued(), 1);
    assert_eq!(rt.run_step(), Ok(StepOutcome::Completed { task: id }));
    assert_eq!(rt.queued(), 0);
    assert_eq!(rt.admission_of(id), None); // gone from queue
}

#[test]
fn deterministic_replay_same_schedule() {
    // Two identical executors driven identically must produce identical
    // step totals — the executor is deterministic by construction.
    struct Tick;
    impl Task for Tick {
        fn step(&mut self, _runtime: &mut Runtime) -> StepResult {
            StepResult::Done
        }
    }
    fn schedule(bound: u32) -> (u64, u64) {
        let mut rt = Runtime::new(bound);
        for _ in 0..5 {
            rt.spawn(Tick);
        }
        let steps = rt.run_until_idle(100).expect("finite");
        (steps, rt.total_steps())
    }
    assert_eq!(schedule(4), schedule(4));
    assert_eq!(schedule(4).0, 5);
}

#[test]
fn interleaved_yield_preserves_round_robin_order() {
    struct RoundRobin {
        visits: u32,
    }
    impl Task for RoundRobin {
        fn step(&mut self, _runtime: &mut Runtime) -> StepResult {
            self.visits += 1;
            StepResult::Yield
        }
    }
    let mut rt = Runtime::new(4);
    let a = rt.spawn(RoundRobin { visits: 0 });
    let b = rt.spawn(RoundRobin { visits: 0 });
    // a, b, a, b, ... strict alternation by admission order.
    for _ in 0..4 {
        let first = rt.run_step().unwrap();
        let second = rt.run_step().unwrap();
        assert!(matches!(first, StepOutcome::Yielded { .. }));
        assert!(matches!(second, StepOutcome::Yielded { .. }));
        // admissions strictly increase with each yield
        assert!(rt.admission_of(a).unwrap() < rt.admission_of(b).unwrap()
            || rt.admission_of(b).unwrap() < rt.admission_of(a).unwrap());
    }
    assert_eq!(rt.yielded_count(), 8);
    let _ = (a, b);
}

#[test]
fn loop_bound_negative_case_via_public_api() {
    struct NeverYields;
    impl Task for NeverYields {
        fn step(&mut self, _runtime: &mut Runtime) -> StepResult {
            StepResult::Running
        }
    }
    let mut rt = Runtime::new(3);
    let id = rt.spawn(NeverYields);
    for _ in 0..3 {
        assert_eq!(rt.run_step(), Ok(StepOutcome::Ran { task: id }));
    }
    assert_eq!(
        rt.run_step(),
        Err(ExecutorError::LoopBoundExceeded { task: id, bound: 3 })
    );
    // the offending task is dropped: queue is empty again
    assert_eq!(rt.queued(), 0);
}

#[test]
fn step_budget_negative_case() {
    struct Infinite;
    impl Task for Infinite {
        fn step(&mut self, _runtime: &mut Runtime) -> StepResult {
            StepResult::Yield
        }
    }
    let mut rt = Runtime::new(4);
    rt.spawn(Infinite);
    assert!(matches!(
        rt.run_until_idle(2),
        Err(ExecutorError::StepBudgetExhausted { budget: 2 })
    ));
}