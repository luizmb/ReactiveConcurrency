// SPDX-License-Identifier: Apache-2.0

import ReactiveConcurrency

// DeferredTaskTResult: race (concurrent choice, not the Alternative; `<|>` is generated)

// raceDeferredTaskResult :: DeferredTask<Result<A,E>> -> DeferredTask<Result<A,E>> -> DeferredTask<Result<A,E>>
// Runs both tasks concurrently; returns the first `.success` and cancels the loser. If both fail,
// returns the last failure. NOT a lawful Alternative — the winner is scheduling-dependent, so it
// is exposed under `race`, not `<|>`.
/// Concurrent race for the DeferredTask-over-Result stack — first .success wins, loser cancelled (scheduling-dependent, NOT a lawful Alternative).
func raceDeferredTaskResult<A: Sendable, E: Error & Sendable>(
    _ lhs: DeferredTask<Result<A, E>>,
    _ rhs: @autoclosure () -> DeferredTask<Result<A, E>>
) -> DeferredTask<Result<A, E>> {
    let captured = rhs()
    return DeferredTask {
        await withTaskGroup(of: Result<A, E>.self) { group in
            group.addTask { await lhs.run() }
            group.addTask { await captured.run() }
            if let first = await group.next() {
                if case .success = first { group.cancelAll(); return first }
                if let second = await group.next() { return second }
                return first
            }
            // Unreachable: the group always has 2 tasks.
            return await lhs.run()
        }
    }
}

// MARK: - Stack surface

public extension DeferredTaskTResult {
    /// Runs `self` and `other` concurrently: the first .success result wins and the loser is
    /// cancelled. Scheduling-dependent, so NOT a lawful Alternative (not `<|>`).
    /// - Parameter other: The competitor.
    /// - Returns: The first .success result, else the last one to finish.
    func race(_ other: @autoclosure () -> DeferredTaskTResult<E, A>) -> DeferredTaskTResult<E, A> {
        DeferredTaskTResult(raceDeferredTaskResult(rawValue, other().rawValue))
    }
}
