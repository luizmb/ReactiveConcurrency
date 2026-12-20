// SPDX-License-Identifier: Apache-2.0

import DataStructure
import ReactiveConcurrency

// PublisherTStateful: outer = Publisher, inner = Stateful
// Type: Publisher<Stateful<S, A>, F>
// An effect producing state transitions. Which transition runs next would depend on an effect's
// result, so there is no lawful bind: applicative only. `<*>` pairs the transitions with Publisher's own
// applicative and threads the state left to right through each pair.

/// Functor map for the Publisher-over-Stateful stack: maps each transition's value.
func mapTPublisherStateful<S, A: Sendable, B: Sendable, F: Error>(
    _ fn: @escaping @Sendable (A) -> B,
    _ effect: Publisher<Stateful<S, A>, F>
) -> Publisher<Stateful<S, B>, F> {
    effect.map { $0.map(fn) }
}

/// Applicative liftA2 for the Publisher-over-Stateful stack: pairs the transitions, threading the state
/// through the left one, then the right one.
func liftA2TPublisherStateful<S, A: Sendable, B: Sendable, C: Sendable, F: Error>(
    _ fn: @escaping @Sendable (A, B) -> C
) -> @Sendable (Publisher<Stateful<S, A>, F>, Publisher<Stateful<S, B>, F>) -> Publisher<Stateful<S, C>, F> {
    { lhs, rhs in liftA2Publisher { left, right in Stateful<S, A>.liftA2(fn)(left, right) }(lhs, rhs) }
}

/// Applicative apply for the Publisher-over-Stateful stack.
func applyTPublisherStateful<S, A: Sendable, B: Sendable, F: Error>(
    _ ff: Publisher<Stateful<S, @Sendable (A) -> B>, F>,
    _ fa: Publisher<Stateful<S, A>, F>
) -> Publisher<Stateful<S, B>, F> {
    liftA2TPublisherStateful { (function: @Sendable (A) -> B, value: A) in function(value) }(ff, fa)
}
