// SPDX-License-Identifier: Apache-2.0

import CoreFP
import DataStructure
import ReactiveConcurrency

// WriterTDeferredTask: outer = Writer, inner = DeferredTask
// Type: Writer<W, DeferredTask<A>>
// The log is a plain value beside the effect, so it can't depend on what the effect produces:
// applicative only (no lawful bind). `<*>` combines the logs left to right and applies the effects
// with DeferredTask's own applicative.

/// Functor map for the Writer-over-DeferredTask stack: maps the effect's values, keeping the log.
func mapTWriterDeferredTask<W: Monoid, A: Sendable, B: Sendable>(
    _ fn: @escaping @Sendable (A) -> B,
    _ writer: Writer<W, DeferredTask<A>>
) -> Writer<W, DeferredTask<B>> {
    writer.mapWriter { $0.map(fn) }
}

/// Applicative liftA2 for the Writer-over-DeferredTask stack: combines the logs and the effects.
func liftA2TWriterDeferredTask<W: Monoid, A: Sendable, B: Sendable, C: Sendable>(
    _ fn: @escaping @Sendable (A, B) -> C
) -> @Sendable (Writer<W, DeferredTask<A>>, Writer<W, DeferredTask<B>>) -> Writer<W, DeferredTask<C>> {
    { lhs, rhs in Writer(liftA2DeferredTask(fn)(lhs.value, rhs.value), W.combine(lhs.log, rhs.log)) }
}

/// Applicative apply for the Writer-over-DeferredTask stack.
func applyTWriterDeferredTask<W: Monoid, A: Sendable, B: Sendable>(
    _ ff: Writer<W, DeferredTask<@Sendable (A) -> B>>,
    _ fa: Writer<W, DeferredTask<A>>
) -> Writer<W, DeferredTask<B>> {
    liftA2TWriterDeferredTask { (function: @Sendable (A) -> B, value: A) in function(value) }(ff, fa)
}
