// SPDX-License-Identifier: Apache-2.0

// Flattening a publisher of publishers has four readings. Only one is the lawful monadic bind:
//
// | Operator | Inner publishers | Lawful `>>=`? |
// |---|---|---|
// | `flatMap` | one at a time, in source order (concat) | yes: the `Monad` instance, `>>-` |
// | `mergeMap` / `mergeMap(maxConcurrent:)` | concurrently, emitted in arrival order | no |
// | `switchMap` / `switchToLatest` | a new element cancels the running inner | no |
// | `exhaustMap` | new elements are ignored while an inner runs | no |
//
// Merging breaks right identity (`m >>= pure ≡ m`): one-element inners run concurrently and can
// come back reordered. Switching and exhausting drop elements. So `flatMap` means concat on every
// type, and the concurrent combinators are named for what they do (#41).

public extension Publisher {
    /// Maps each element to a publisher and concatenates their outputs: each inner publisher runs
    /// to completion before the next element's starts (Rx's `concatMap`; the monadic bind).
    ///
    /// The output order is the source order, so the monad laws hold. The first failure, upstream or
    /// inner, ends the stream. Upstream is not read while an inner publisher runs, which is
    /// natural backpressure. For concurrent inner publishers, use ``mergeMap(_:)``.
    /// - Parameter transform: A closure mapping each element to an inner publisher.
    /// - Returns: A publisher of every inner output, in source order.
    func flatMap<T: Sendable>(
        _ transform: @escaping @Sendable (Output) -> Publisher<T, Failure>
    ) -> Publisher<T, Failure> {
        _operator { downstream, upstream in
            for await result in upstream {
                switch result {
                case let .success(value):
                    for await inner in transform(value)._stream.factory() {
                        if case .failure = inner { _ = downstream.yield(inner); downstream.finish(); return }
                        if case .terminated = downstream.yield(inner) { return }
                    }
                case let .failure(error):
                    _ = downstream.yield(.failure(error)); downstream.finish(); return
                }
            }
            downstream.finish()
        }
    }

    /// Maps each element to a publisher and merges their outputs, running at most `maxConcurrent`
    /// inner publishers at once (Rx's `mergeMap(f, concurrent:)`, Combine's
    /// `flatMap(maxPublishers:)`).
    ///
    /// Upstream consumption pauses when all slots are taken, providing natural backpressure.
    /// The bound costs nothing up front, so any value (`Int.max` included) starts immediately.
    /// A bound below 1 is treated as 1, which is ``flatMap(_:)-method``. Not a lawful bind: outputs come in
    /// arrival order.
    /// - Parameters:
    ///   - maxConcurrent: The maximum number of inner publishers active at once (at least 1).
    ///   - transform: A closure mapping each element to an inner publisher.
    /// - Returns: A publisher that emits the inner outputs in arrival order.
    func mergeMap<T: Sendable>(
        maxConcurrent: Int,
        _ transform: @escaping @Sendable (Output) -> Publisher<T, Failure>
    ) -> Publisher<T, Failure> {
        let selfFactory = _stream.factory
        let limit = Swift.max(1, maxConcurrent)
        return Publisher<T, Failure>(DeferredStream {
            let upstream = selfFactory()
            return AsyncStream<Result<T, Failure>> { raw in
                // The outer loop and every inner child write downstream: the gate keeps the first
                // failure the last event.
                let gate = TerminalGate(raw)
                let task = Task {
                    await withTaskGroup(of: Void.self) { group in
                        // Inner publishers still running. When the bound is reached, the loop waits
                        // for one to finish before taking the next upstream element: O(1) for any
                        // bound, with the same backpressure as a pre-filled slot stream.
                        var active = 0
                        outer: for await result in upstream {
                            switch result {
                            case let .success(value):
                                if active == limit {
                                    await group.next()
                                    active -= 1
                                }
                                guard !Task.isCancelled else { break outer }
                                let inner = transform(value)._stream.factory()
                                active += 1
                                group.addTask {
                                    for await r in inner {
                                        if case .failure = r { gate.finish(with: r); return }
                                        guard gate.yield(r) else { return }
                                    }
                                }
                            case let .failure(e):
                                gate.finish(with: .failure(e)); break outer
                            }
                        }
                        for await _ in group {}
                    }
                    gate.finish()
                }
                raw.onTermination = { _ in task.cancel() }
            }
        })
    }
}

public extension Publisher {
    /// Maps each element to a publisher and merges all of their outputs, with unbounded concurrency
    /// (Rx's `mergeMap`, Combine's `flatMap`).
    ///
    /// All inner publishers run concurrently; the first failure (upstream or any inner) seals the
    /// downstream. Not a lawful bind: outputs come in arrival order, so even one-element inners can
    /// be reordered. For source order, use ``flatMap(_:)-method``.
    /// - Parameter transform: A closure mapping each element to an inner publisher.
    /// - Returns: A publisher that emits the inner outputs in arrival order.
    func mergeMap<T: Sendable>(
        _ transform: @escaping @Sendable (Output) -> Publisher<T, Failure>
    ) -> Publisher<T, Failure> {
        let selfFactory = _stream.factory
        return Publisher<T, Failure>(DeferredStream {
            let upstream = selfFactory()
            return AsyncStream<Result<T, Failure>> { raw in
                // The outer loop and every inner child write downstream: the gate keeps the first
                // failure the last event.
                let gate = TerminalGate(raw)
                let task = Task {
                    await withTaskGroup(of: Void.self) { group in
                        outer: for await result in upstream {
                            switch result {
                            case let .success(value):
                                let inner = transform(value)
                                group.addTask {
                                    for await innerResult in inner._stream.factory() {
                                        if case .failure = innerResult { gate.finish(with: innerResult); return }
                                        guard gate.yield(innerResult) else { return }
                                    }
                                }
                            case let .failure(error):
                                gate.finish(with: .failure(error))
                                break outer
                            }
                        }
                        for await _ in group {}
                    }
                    gate.finish()
                }
                raw.onTermination = { _ in task.cancel() }
            }
        })
    }

    /// Flattens a publisher of publishers, forwarding only the most recent inner publisher's elements.
    ///
    /// Cancels the current inner publisher whenever a new upstream value arrives.
    /// - Returns: A publisher that emits values from the latest inner publisher.
    func switchToLatest<T: Sendable>() -> Publisher<T, Failure>
    where Output == Publisher<T, Failure> {
        _operator { raw, upstream in
            // The outer loop and the current inner task write downstream: the gate keeps the
            // first failure the last event.
            let gate = TerminalGate(raw)
            var innerTask: Task<Void, Never>?
            for await result in upstream {
                switch result {
                case let .success(inner):
                    innerTask?.cancel()
                    innerTask = Task {
                        for await innerResult in inner._stream.factory() {
                            guard !Task.isCancelled else { return }
                            if case .failure = innerResult { gate.finish(with: innerResult); return }
                            guard gate.yield(innerResult) else { return }
                        }
                    }
                case let .failure(error):
                    innerTask?.cancel()
                    gate.finish(with: .failure(error))
                    return
                }
            }
            // Outer completed normally: let the still-running latest inner finish delivering its
            // values before completing (Combine completes only after the outer AND the last inner
            // complete). Cancelling here — as the old code did — silently dropped in-flight values.
            await innerTask?.value
            gate.finish()
        }
    }

    /// Maps each element to a publisher and emits only the latest one's outputs: a new element
    /// cancels the running inner publisher (Rx's `switchMap`, RxSwift's `flatMapLatest`).
    ///
    /// `map(transform).switchToLatest()`. Not a lawful bind: it drops the cancelled inners' values.
    /// - Parameter transform: A closure mapping each element to an inner publisher.
    /// - Returns: A publisher of the latest inner publisher's outputs.
    func switchMap<T: Sendable>(
        _ transform: @escaping @Sendable (Output) -> Publisher<T, Failure>
    ) -> Publisher<T, Failure> {
        map(transform).switchToLatest()
    }

    /// Maps each element to a publisher, ignoring elements that arrive while an inner publisher is
    /// still running (Rx's `exhaustMap`, RxSwift's `flatMapFirst`).
    ///
    /// Useful for "ignore taps while the request is in flight". Not a lawful bind: it drops the
    /// elements that arrive while busy. The stream finishes after the upstream and the running
    /// inner publisher both finish; the first failure ends it.
    /// - Parameter transform: A closure mapping each element to an inner publisher.
    /// - Returns: A publisher of the outputs of the inner publishers that ran.
    func exhaustMap<T: Sendable>(
        _ transform: @escaping @Sendable (Output) -> Publisher<T, Failure>
    ) -> Publisher<T, Failure> {
        _operator { raw, upstream in
            // The outer loop and the running inner task write downstream: the gate keeps the
            // first failure the last event.
            let gate = TerminalGate(raw)
            let busy = Locked(false)
            var innerTask: Task<Void, Never>?
            for await result in upstream {
                switch result {
                case let .success(value):
                    guard busy.withLock({ wasBusy in
                        defer { wasBusy = true }
                        return !wasBusy
                    }) else { continue }
                    let inner = transform(value)._stream.factory()
                    innerTask = Task {
                        defer { busy.withLock { $0 = false } }
                        for await innerResult in inner {
                            if case .failure = innerResult { gate.finish(with: innerResult); return }
                            guard gate.yield(innerResult) else { return }
                        }
                    }
                case let .failure(error):
                    innerTask?.cancel()
                    gate.finish(with: .failure(error))
                    return
                }
            }
            await innerTask?.value
            gate.finish()
        }
    }
}
