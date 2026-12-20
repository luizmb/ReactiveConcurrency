// SPDX-License-Identifier: Apache-2.0

import CoreFP
import DataStructure
import ReactiveConcurrency

// WriterTPublisher: outer = Writer, inner = Publisher
// Type: Writer<W, Publisher<A, F>>
// The log is a plain value beside the effect, so it can't depend on what the effect produces:
// applicative only (no lawful bind). `<*>` combines the logs left to right and applies the effects
// with Publisher's own applicative.

/// Functor map for the Writer-over-Publisher stack: maps the effect's values, keeping the log.
func mapTWriterPublisher<W: Monoid, A: Sendable, B: Sendable, F: Error>(
    _ fn: @escaping @Sendable (A) -> B,
    _ writer: Writer<W, Publisher<A, F>>
) -> Writer<W, Publisher<B, F>> {
    writer.mapWriter { $0.map(fn) }
}

/// Applicative liftA2 for the Writer-over-Publisher stack: combines the logs and the effects.
func liftA2TWriterPublisher<W: Monoid, A: Sendable, B: Sendable, C: Sendable, F: Error>(
    _ fn: @escaping @Sendable (A, B) -> C
) -> @Sendable (Writer<W, Publisher<A, F>>, Writer<W, Publisher<B, F>>) -> Writer<W, Publisher<C, F>> {
    { lhs, rhs in Writer(liftA2Publisher(fn)(lhs.value, rhs.value), W.combine(lhs.log, rhs.log)) }
}

/// Applicative apply for the Writer-over-Publisher stack.
func applyTWriterPublisher<W: Monoid, A: Sendable, B: Sendable, F: Error>(
    _ ff: Writer<W, Publisher<@Sendable (A) -> B, F>>,
    _ fa: Writer<W, Publisher<A, F>>
) -> Writer<W, Publisher<B, F>> {
    liftA2TWriterPublisher { (function: @Sendable (A) -> B, value: A) in function(value) }(ff, fa)
}
