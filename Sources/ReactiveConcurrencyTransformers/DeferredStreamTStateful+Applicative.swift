// SPDX-License-Identifier: Apache-2.0

import DataStructure
import ReactiveConcurrency

// DeferredStreamTStateful: outer = DeferredStream, inner = Stateful
// Type: DeferredStream<Stateful<S, A>>
// An effect producing state transitions. Which transition runs next would depend on an effect's
// result, so there is no lawful bind: applicative only. `<*>` pairs the transitions with DeferredStream's own
// applicative and threads the state left to right through each pair.

/// Functor map for the DeferredStream-over-Stateful stack: maps each transition's value.
func mapTDeferredStreamStateful<S, A: Sendable, B: Sendable>(
    _ fn: @escaping @Sendable (A) -> B,
    _ effect: DeferredStream<Stateful<S, A>>
) -> DeferredStream<Stateful<S, B>> {
    effect.map { $0.map(fn) }
}

/// Applicative liftA2 for the DeferredStream-over-Stateful stack: pairs the transitions, threading the state
/// through the left one, then the right one.
func liftA2TDeferredStreamStateful<S, A: Sendable, B: Sendable, C: Sendable>(
    _ fn: @escaping @Sendable (A, B) -> C
) -> @Sendable (DeferredStream<Stateful<S, A>>, DeferredStream<Stateful<S, B>>) -> DeferredStream<Stateful<S, C>> {
    { lhs, rhs in liftA2DeferredStream { left, right in Stateful<S, A>.liftA2(fn)(left, right) }(lhs, rhs) }
}

/// Applicative apply for the DeferredStream-over-Stateful stack.
func applyTDeferredStreamStateful<S, A: Sendable, B: Sendable>(
    _ ff: DeferredStream<Stateful<S, @Sendable (A) -> B>>,
    _ fa: DeferredStream<Stateful<S, A>>
) -> DeferredStream<Stateful<S, B>> {
    liftA2TDeferredStreamStateful { (function: @Sendable (A) -> B, value: A) in function(value) }(ff, fa)
}
