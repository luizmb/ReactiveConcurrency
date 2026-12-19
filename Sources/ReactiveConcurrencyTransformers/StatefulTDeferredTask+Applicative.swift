// SPDX-License-Identifier: Apache-2.0

import DataStructure
import ReactiveConcurrency

// StatefulTDeferredTask: outer = Stateful, inner = DeferredTask
// Type: Stateful<S, DeferredTask<A>>
//
// State is threaded synchronously; async execution happens later when the task runs.
// No `inout` crossing an async boundary.

/// apply for StatefulTDeferredTask
func applyStatefulDeferredTask<S, A: Sendable, B: Sendable>(
    _ sf: Stateful<S, DeferredTask<@Sendable (A) -> B>>,
    _ sa: Stateful<S, DeferredTask<A>>
) -> Stateful<S, DeferredTask<B>> {
    Stateful<S, DeferredTask<B>> { s in
        let dtF = sf.runInPlace(&s)
        let dtA = sa.runInPlace(&s)
        return applyDeferredTask(dtF, dtA)
    }
}

/// liftA2 for StatefulTDeferredTask
func liftA2StatefulDeferredTask<S, A: Sendable, B: Sendable, C: Sendable>(
    _ fn: @escaping @Sendable (A, B) -> C
) -> @Sendable (Stateful<S, DeferredTask<A>>, Stateful<S, DeferredTask<B>>) -> Stateful<S, DeferredTask<C>> {
    { sa, sb in
        Stateful<S, DeferredTask<C>> { s in
            let dtA = sa.runInPlace(&s)
            let dtB = sb.runInPlace(&s)
            return liftA2DeferredTask(fn)(dtA, dtB)
        }
    }
}

/// seqRight for StatefulTDeferredTask
func seqRightStatefulDeferredTask<S, A: Sendable, B: Sendable>(
    _ lhs: Stateful<S, DeferredTask<A>>,
    _ rhs: Stateful<S, DeferredTask<B>>
) -> Stateful<S, DeferredTask<B>> {
    Stateful<S, DeferredTask<B>> { s in lhs.runInPlace(&s).seqRight(rhs.runInPlace(&s)) }
}

/// seqLeft for StatefulTDeferredTask
func seqLeftStatefulDeferredTask<S, A: Sendable, B: Sendable>(
    _ lhs: Stateful<S, DeferredTask<A>>,
    _ rhs: Stateful<S, DeferredTask<B>>
) -> Stateful<S, DeferredTask<A>> {
    Stateful<S, DeferredTask<A>> { s in lhs.runInPlace(&s).seqLeft(rhs.runInPlace(&s)) }
}
