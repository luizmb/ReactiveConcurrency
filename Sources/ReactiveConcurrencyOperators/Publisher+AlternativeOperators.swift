// SPDX-License-Identifier: Apache-2.0

import CoreFPOperators
import ReactiveConcurrency

// (<|>) :: Publisher a e -> Publisher a e -> Publisher a e
// Concatenation: all of lhs, then all of rhs (only if lhs finished without failing).

/// Alternative as concatenation: all of `lhs`, then all of `rhs` (subscribed only when `lhs` finishes
/// without failing). A lawful monoid with `empty`, agreeing with the concat bind `>>-`. For
/// interleaving, use `merge(with:)`.
public func <|> <A: Sendable, E: Error>(
    _ lhs: Publisher<A, E>,
    _ rhs: @autoclosure () -> Publisher<A, E>
) -> Publisher<A, E> {
    Publisher<A, E>.alt(lhs, rhs())
}
