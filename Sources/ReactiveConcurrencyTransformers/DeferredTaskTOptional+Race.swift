// SPDX-License-Identifier: Apache-2.0

import ReactiveConcurrency

// DeferredTaskTOptional: race (concurrent choice, not the Alternative; `<|>` is generated)

// raceDeferredTaskOptional :: DeferredTask<A?> -> DeferredTask<A?> -> DeferredTask<A?>
// Runs both tasks concurrently; returns the first non-nil result and cancels the loser.
// If both return nil, returns nil. NOT a lawful Alternative — the winner is scheduling-dependent,
// so it is exposed under `race`, not `<|>`.
/// Concurrent race for the DeferredTask-over-Optional stack — first non-nil wins, loser cancelled (scheduling-dependent, NOT a lawful Alternative).
func raceDeferredTaskOptional<A: Sendable>(
    _ lhs: DeferredTask<A?>,
    _ rhs: @autoclosure () -> DeferredTask<A?>
) -> DeferredTask<A?> {
    let captured = rhs()
    return DeferredTask {
        await withTaskGroup(of: A?.self) { group in
            group.addTask { await lhs.run() }
            group.addTask { await captured.run() }
            for await value in group {
                if let v = value { group.cancelAll(); return v }
            }
            return nil
        }
    }
}

// MARK: - Stack surface

public extension DeferredTaskTOptional {
    /// Runs `self` and `other` concurrently: the first non-nil result wins and the loser is
    /// cancelled. Scheduling-dependent, so NOT a lawful Alternative (not `<|>`).
    /// - Parameter other: The competitor.
    /// - Returns: The first non-nil result, else the last one to finish.
    func race(_ other: @autoclosure () -> DeferredTaskTOptional<A>) -> DeferredTaskTOptional<A> {
        DeferredTaskTOptional(raceDeferredTaskOptional(rawValue, other().rawValue))
    }
}
