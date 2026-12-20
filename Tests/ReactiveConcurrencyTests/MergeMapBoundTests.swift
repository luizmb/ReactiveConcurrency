// SPDX-License-Identifier: Apache-2.0

@testable import ReactiveConcurrency
import Testing

// Regression tests for #44: the bounded merge (then `flatMap(maxPublishers:)`) pre-filled one slot per allowed publisher, so a
// large bound (`.max`) never started and a bound of 0 waited forever for its first slot.
@Suite(.timeLimit(.minutes(1))) struct MergeMapBoundTests {
    private func collected(_ maxPublishers: Int) async -> [Int] {
        await Publisher<Int, Never>.sequence([1, 2, 3])
            .mergeMap(maxConcurrent: maxPublishers) { .just($0 * 10) }
            .collect()
            .firstResultTask()
            .run()
            .flatMap { try? $0.get() }
            .map { $0.sorted() } ?? []
    }

    @Test(arguments: [Int.min, -1, 0, 1, 3, 1_000_000, 100_000_000, Int.max])
    func anyBoundFinishesWithEveryInner(_ maxPublishers: Int) async {
        #expect(await collected(maxPublishers) == [10, 20, 30])
    }

    @Test func nonPositiveBoundRunsOneInnerAtATimeInSourceOrder() async {
        let result = await Publisher<Int, Never>.sequence(1...3)
            .mergeMap(maxConcurrent: 0) { n in Publisher<Int, Never>.sequence([n * 10, n * 10 + 1]) }
            .collect()
            .firstResultTask()
            .run()
        #expect((try? result?.get()) == [10, 11, 20, 21, 30, 31])
    }

    @Test(arguments: [1, 2, 3])
    func neverRunsMoreInnersThanTheBound(_ maxPublishers: Int) async {
        let counts = Locked((active: 0, peak: 0))
        let result = await Publisher<Int, Never>.sequence(1...8)
            .mergeMap(maxConcurrent: maxPublishers) { n in
                Publisher<Int, Never> { continuation in
                    counts.withLock { $0.active += 1; $0.peak = max($0.peak, $0.active) }
                    for _ in 0..<50 {
                        await Task.yield()
                    }
                    counts.withLock { $0.active -= 1 }
                    continuation.yield(n)
                }
            }
            .collect()
            .firstResultTask()
            .run()
        #expect((try? result?.get())?.sorted() == Array(1...8))
        #expect(counts.withLock(\.peak) <= maxPublishers)
    }

    @Test func cancellingWhileTheBoundIsFullStopsAllWork() async {
        let started = Locked(0)
        let upstream = PassthroughSubject<Int, Never>()
        let cancellable = upstream.eraseToPublisher()
            .mergeMap(maxConcurrent: 1) { _ in
                Publisher<Int, Never> { continuation in
                    started.withLock { $0 += 1 }
                    while !continuation.isCancelled {
                        await Task.yield()
                    }
                }
            }
            .sink { _ in }
        for _ in 0..<20 {
            await Task.yield()
        }
        upstream.send(1)
        upstream.send(2)
        for _ in 0..<200 where started.withLock({ $0 }) == 0 {
            await Task.yield()
        }
        cancellable.cancel()
        upstream.send(3)
        for _ in 0..<200 {
            await Task.yield()
        }
        // The first inner holds the only slot until cancelled; the others never start.
        #expect(started.withLock { $0 } == 1)
    }
}
