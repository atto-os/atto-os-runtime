# Executor model (`attos-runtime`)

Contract for the deterministic cooperative executor, and an honest account of
what the current tests prove vs. what remains open.

## Model

- **Admission sequence.** Every task is admitted with a unique, strictly
  increasing `AdmissionSeq` (`u64`). Spawns take the next number; every
  cooperative **yield re-admits** the task with a *fresh* number at the back
  of the queue. Consequence: the run queue is always ordered by admission,
  and no two queued tasks ever share a sequence.
- **Cooperative steps.** `Runtime::run_step` runs exactly one step of the
  head task. Tasks return `Running` (re-queued at the back), `Yield`
  (re-admitted at the back) or `Done` (dropped). There is no preemption:
  a step is atomic with respect to the executor.
- **Loop-detection bound.** `loop_bound` is the maximum number of
  consecutive `Running` steps a task may take before the next one raises
  `ExecutorError::LoopBoundExceeded` (fail-closed; the offending task is
  dropped). `loop_bound = 0` asserts every admission must yield or finish
  on its first step.
- **Budget.** `run_until_idle(budget)` stops fail-closed with
  `StepBudgetExhausted` rather than looping forever on non-terminating work.
- **Re-entrancy.** A task receives `&mut Runtime` during its step and may
  spawn sub-tasks; those are admitted behind the spawner's own re-queue.

Freestanding fit: `#![no_std]`, `#![forbid(unsafe_code)]`, zero external
dependencies, `alloc` only (`VecDeque`, `Box`).

## What is tested

Unit tests (`src/lib.rs`): idle queue, admission uniqueness/increase,
admission-order dispatch, yield re-admission with fresh sequence and correct
queue position, loop-bound exceeded (incl. `bound = 0`), `Done` removal,
budget exhaustion, spawn-during-step.

Integration tests (`tests/integration.rs`): public-API spawn/run/complete
roundtrip, deterministic replay (same schedule ⇒ same step counts),
interleaved round-robin yields, loop-bound and budget negative cases.

## What is NOT yet proven

- No fairness theorem: round-robin emerges from admission ordering, but no
  starvation bound is stated or checked (a task that always yields still
  waits for the whole queue — bounded by queue length, not proven here).
- The loop bound detects *local* livelock (one task never yielding); it does
  not bound total system work — that is the caller's `budget`.
- No `no_std` bare-metal target build is wired yet; `alloc` usage assumes a
  global allocator exists on the target.
- Interaction with kernel mailboxes (`atto-os-kernel`) is not modeled; the
  executor here is task-local, not actor-mail driven.