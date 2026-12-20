// SPDX-License-Identifier: Apache-2.0

import DataStructure
import ReactiveConcurrency

// StatefulTPublisher: outer = Stateful, inner = Publisher
// Type: Stateful<S, Publisher<A, F>>
// State threads synchronously; streaming happens later when subscribed.
// (No Monad: capturing inout state across the async stream boundary isn't expressible —
// matches StatefulTDeferredStream.)

/// Applicative apply for the Stateful-over-Publisher stack.
func applyStatefulPublisher<S, A: Sendable, B: Sendable, F: Error>(
    _ sf: Stateful<S, Publisher<@Sendable (A) -> B, F>>,
    _ sa: Stateful<S, Publisher<A, F>>
) -> Stateful<S, Publisher<B, F>> {
    Stateful<S, Publisher<B, F>> { s in
        let pf = sf.runInPlace(&s)
        let pa = sa.runInPlace(&s)
        return applyPublisher(pf, pa)
    }
}

/// Applicative liftA2 for the Stateful-over-Publisher stack: runs both effects and combines their results with fn.
func liftA2StatefulPublisher<S, A: Sendable, B: Sendable, C: Sendable, F: Error>(
    _ fn: @escaping @Sendable (A, B) -> C
) -> @Sendable (Stateful<S, Publisher<A, F>>, Stateful<S, Publisher<B, F>>) -> Stateful<S, Publisher<C, F>> {
    { sa, sb in
        Stateful<S, Publisher<C, F>> { s in
            let pa = sa.runInPlace(&s)
            let pb = sb.runInPlace(&s)
            return liftA2Publisher(fn)(pa, pb)
        }
    }
}

/// Applicative seqRight for the Stateful-over-Publisher stack: sequences both effects, keeps the right result.
func seqRightStatefulPublisher<S, A: Sendable, B: Sendable, F: Error>(
    _ lhs: Stateful<S, Publisher<A, F>>,
    _ rhs: Stateful<S, Publisher<B, F>>
) -> Stateful<S, Publisher<B, F>> {
    Stateful<S, Publisher<B, F>> { s in lhs.runInPlace(&s).seqRight(rhs.runInPlace(&s)) }
}

/// Applicative seqLeft for the Stateful-over-Publisher stack: sequences both effects, keeps the left result.
func seqLeftStatefulPublisher<S, A: Sendable, B: Sendable, F: Error>(
    _ lhs: Stateful<S, Publisher<A, F>>,
    _ rhs: Stateful<S, Publisher<B, F>>
) -> Stateful<S, Publisher<A, F>> {
    Stateful<S, Publisher<A, F>> { s in lhs.runInPlace(&s).seqLeft(rhs.runInPlace(&s)) }
}
