// SPDX-License-Identifier: Apache-2.0

import CoreFP
import DataStructure
import ReactiveConcurrency

// WriterTDeferredStream: outer = Writer, inner = DeferredStream
// Type: Writer<W, DeferredStream<A>>
// The log is a plain value beside the effect, so it can't depend on what the effect produces:
// applicative only (no lawful bind). `<*>` combines the logs left to right and applies the effects
// with DeferredStream's own applicative.

/// Functor map for the Writer-over-DeferredStream stack: maps the effect's values, keeping the log.
func mapTWriterDeferredStream<W: Monoid, A: Sendable, B: Sendable>(
    _ fn: @escaping @Sendable (A) -> B,
    _ writer: Writer<W, DeferredStream<A>>
) -> Writer<W, DeferredStream<B>> {
    writer.mapWriter { $0.map(fn) }
}

/// Applicative liftA2 for the Writer-over-DeferredStream stack: combines the logs and the effects.
func liftA2TWriterDeferredStream<W: Monoid, A: Sendable, B: Sendable, C: Sendable>(
    _ fn: @escaping @Sendable (A, B) -> C
) -> @Sendable (Writer<W, DeferredStream<A>>, Writer<W, DeferredStream<B>>) -> Writer<W, DeferredStream<C>> {
    { lhs, rhs in Writer(liftA2DeferredStream(fn)(lhs.value, rhs.value), W.combine(lhs.log, rhs.log)) }
}

/// Applicative apply for the Writer-over-DeferredStream stack.
func applyTWriterDeferredStream<W: Monoid, A: Sendable, B: Sendable>(
    _ ff: Writer<W, DeferredStream<@Sendable (A) -> B>>,
    _ fa: Writer<W, DeferredStream<A>>
) -> Writer<W, DeferredStream<B>> {
    liftA2TWriterDeferredStream { (function: @Sendable (A) -> B, value: A) in function(value) }(ff, fa)
}
