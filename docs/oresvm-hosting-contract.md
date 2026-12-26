# Carry the OresVM hosting model into a freestanding runtime

Draft for review · [AttoOS design proposal](https://github.com/atto-os/.github/pull/5)

OresVM hosts ores-scheduler, host capabilities and AOT entry points. Atto Theatre supervises actors. Keep actor policy portable while moving privileged enforcement from a Linux adapter to the AttoOS kernel. Guest execution requires full AOT and compiler-managed reclamation with no tracing guest GC or interpreter fallback.

## A turn across two workers

1. Resolve the destination actor and its current placement. Acquire exclusive execution and validate the local attachment. Install the restricted principal context before invoking the AOT entry point.
2. When I/O suspends the turn, store the continuation, owned values, cancellation state and operation identity. Release the worker. The actor's heap and continuation remain under actor ownership.
3. On completion, check the operation generation, VM membership and grant validity before resuming on an eligible worker. Cancellation and completion must elect one terminal path that releases each retained value once.
4. A domain fault goes to the supervisor with the affected attachment and actor IDs. Suppress stale callbacks even after a worker restarts.

## Portability check

Repeat with one worker and several. Force a worker change between suspension and completion. Require identical authorization results and reclamation counts. During hibernation persist logical state and pending operation IDs only where recovery is defined. Reconstruct capabilities under current policy. Reject raw pointers and host file descriptors in portable snapshots.
