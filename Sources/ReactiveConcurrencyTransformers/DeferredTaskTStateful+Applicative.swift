// SPDX-License-Identifier: Apache-2.0

import DataStructure
import ReactiveConcurrency

// DeferredTaskTStateful: outer = DeferredTask, inner = Stateful
// Type: DeferredTask<Stateful<S, A>>
// An effect producing state transitions. Which transition runs next would depend on an effect's
// result, so there is no lawful bind: applicative only. `<*>` pairs the transitions with DeferredTask's own
// applicative and threads the state left to right through each pair.

/// Functor map for the DeferredTask-over-Stateful stack: maps each transition's value.
func mapTDeferredTaskStateful<S, A: Sendable, B: Sendable>(
    _ fn: @escaping @Sendable (A) -> B,
    _ effect: DeferredTask<Stateful<S, A>>
) -> DeferredTask<Stateful<S, B>> {
    effect.map { $0.map(fn) }
}

/// Applicative liftA2 for the DeferredTask-over-Stateful stack: pairs the transitions, threading the state
/// through the left one, then the right one.
func liftA2TDeferredTaskStateful<S, A: Sendable, B: Sendable, C: Sendable>(
    _ fn: @escaping @Sendable (A, B) -> C
) -> @Sendable (DeferredTask<Stateful<S, A>>, DeferredTask<Stateful<S, B>>) -> DeferredTask<Stateful<S, C>> {
    { lhs, rhs in liftA2DeferredTask { left, right in Stateful<S, A>.liftA2(fn)(left, right) }(lhs, rhs) }
}

/// Applicative apply for the DeferredTask-over-Stateful stack.
func applyTDeferredTaskStateful<S, A: Sendable, B: Sendable>(
    _ ff: DeferredTask<Stateful<S, @Sendable (A) -> B>>,
    _ fa: DeferredTask<Stateful<S, A>>
) -> DeferredTask<Stateful<S, B>> {
    liftA2TDeferredTaskStateful { (function: @Sendable (A) -> B, value: A) in function(value) }(ff, fa)
}
