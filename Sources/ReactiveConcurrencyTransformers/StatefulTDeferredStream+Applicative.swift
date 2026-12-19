// SPDX-License-Identifier: Apache-2.0

import DataStructure
import ReactiveConcurrency

// StatefulTDeferredStream: outer = Stateful, inner = DeferredStream
// Type: Stateful<S, DeferredStream<A>>
//
// State is threaded synchronously; streaming happens later when iterated.

/// apply for StatefulTDeferredStream
func applyStatefulDeferredStream<S, A: Sendable, B: Sendable>(
    _ sf: Stateful<S, DeferredStream<@Sendable (A) -> B>>,
    _ sa: Stateful<S, DeferredStream<A>>
) -> Stateful<S, DeferredStream<B>> {
    Stateful<S, DeferredStream<B>> { s in
        let dsF = sf.runInPlace(&s)
        let dsA = sa.runInPlace(&s)
        return applyDeferredStream(dsF, dsA)
    }
}

/// liftA2 for StatefulTDeferredStream
func liftA2StatefulDeferredStream<S, A: Sendable, B: Sendable, C: Sendable>(
    _ fn: @escaping @Sendable (A, B) -> C
) -> @Sendable (Stateful<S, DeferredStream<A>>, Stateful<S, DeferredStream<B>>) -> Stateful<S, DeferredStream<C>> {
    { sa, sb in
        Stateful<S, DeferredStream<C>> { s in
            let dsA = sa.runInPlace(&s)
            let dsB = sb.runInPlace(&s)
            return liftA2DeferredStream(fn)(dsA, dsB)
        }
    }
}

/// seqRight for StatefulTDeferredStream
func seqRightStatefulDeferredStream<S, A: Sendable, B: Sendable>(
    _ lhs: Stateful<S, DeferredStream<A>>,
    _ rhs: Stateful<S, DeferredStream<B>>
) -> Stateful<S, DeferredStream<B>> {
    Stateful<S, DeferredStream<B>> { s in lhs.runInPlace(&s).seqRight(rhs.runInPlace(&s)) }
}

/// seqLeft for StatefulTDeferredStream
func seqLeftStatefulDeferredStream<S, A: Sendable, B: Sendable>(
    _ lhs: Stateful<S, DeferredStream<A>>,
    _ rhs: Stateful<S, DeferredStream<B>>
) -> Stateful<S, DeferredStream<A>> {
    Stateful<S, DeferredStream<A>> { s in lhs.runInPlace(&s).seqLeft(rhs.runInPlace(&s)) }
}
