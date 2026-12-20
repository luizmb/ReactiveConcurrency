// SPDX-License-Identifier: Apache-2.0

public extension Publisher {
    /// Moves the failure channel into the values: every value becomes `.success`, and a failure
    /// becomes a final `.failure` value before the stream finishes. The result never fails.
    ///
    /// The inverse of ``dematerialize()``: `p.materialize().dematerialize()` behaves like `p`.
    /// - Returns: A publisher of `Result`s that never fails.
    func materialize() -> Publisher<Result<Output, Failure>, Never> {
        // A Publisher's failure is its last event, so a plain map keeps it last.
        Publisher<Result<Output, Failure>, Never>(_stream.map { .success($0) })
    }
}

public extension Publisher where Failure == Never {
    /// Moves `Result` values back into the failure channel: `.success` values are emitted, and the
    /// first `.failure` fails the stream, which ends it.
    ///
    /// Ordered and cheap: no inner publishers, no task group. Use it instead of
    /// `flatMap(\.publisher)` to collapse a `Publisher<Result<T, E>, Never>`. The inverse of
    /// ``materialize()``.
    /// - Returns: A publisher of the success values that fails with the first failure.
    func dematerialize<T: Sendable, E: Error>() -> Publisher<T, E> where Output == Result<T, E> {
        _tryOperator { downstream, upstream in
            for await event in upstream {
                guard case let .success(result) = event else { continue }
                if case .failure = result { _ = downstream.yield(result); downstream.finish(); return }
                if case .terminated = downstream.yield(result) { return }
            }
            downstream.finish()
        }
    }
}
