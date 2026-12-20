// SPDX-License-Identifier: Apache-2.0

import DataStructure
import ReactiveConcurrency

// PublisherTEither: outer = Publisher, inner = Either
// Type: Publisher<Either<L, A>, F>

// flatMapT: .left propagates; .right(a) proceeds through fn. Ordered concat (the lawful flatMap)
// preserves element order, matching the DeferredStream transformer's concat semantics.
/// Monadic bind for the Publisher-over-Either stack: .left short-circuits; .right threads through fn.
func flatMapTPublisherEither<L: Sendable, A: Sendable, B: Sendable, F: Error>(
    _ publisher: Publisher<Either<L, A>, F>,
    _ fn: @escaping @Sendable (A) -> Publisher<Either<L, B>, F>
) -> Publisher<Either<L, B>, F> {
    publisher.flatMap { either in
        switch either {
        case let .right(a): fn(a)
        case let .left(l): Publisher<Either<L, B>, F>.just(.left(l))
        }
    }
}
