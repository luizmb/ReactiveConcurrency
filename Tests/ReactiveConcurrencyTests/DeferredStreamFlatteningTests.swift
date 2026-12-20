// SPDX-License-Identifier: Apache-2.0

@testable import ReactiveConcurrency
import Testing

/// A stream driven by an async body, which may wait on what the consumer has received so far.
private func stream<A: Sendable>(_ body: @escaping @Sendable (AsyncStream<A>.Continuation) async -> Void) -> DeferredStream<A> {
    DeferredStream {
        AsyncStream { continuation in
            let task = Task {
                await body(continuation)
                continuation.finish()
            }
            continuation.onTermination = { _ in task.cancel() }
        }
    }
}

/// Yields to other tasks until `condition` holds, or gives up after a bounded number of tries.
private func waitUntil(_ condition: @Sendable () -> Bool) async {
    for _ in 0..<10_000 where !condition() {
        await Task.yield()
    }
}

/// Collects every element, appending to `received` as each arrives so upstreams can observe it.
private func collect<A: Sendable>(_ stream: DeferredStream<A>, into received: Locked<[A]> = Locked([])) async -> [A] {
    for await element in stream {
        received.withLock { $0.append(element) }
    }
    return received.withLock { $0 }
}

/// Inner streams that each wait until `count` of them run at once (or give up), recording the peak.
private func overlapping(_ counts: Locked<(active: Int, peak: Int)>, until count: Int) -> @Sendable (Int) -> DeferredStream<Int> {
    { n in
        stream { continuation in
            counts.withLock { counts in
                counts.active += 1
                counts.peak = max(counts.peak, counts.active)
            }
            await waitUntil { counts.withLock(\.peak) >= count }
            counts.withLock { $0.active -= 1 }
            continuation.yield(n)
        }
    }
}

@Suite(.timeLimit(.minutes(1)))
struct DeferredStreamFlatteningTests {
    @Test func mergeMapRunsInnersConcurrently() async {
        let counts = Locked((active: 0, peak: 0))
        let result = await collect(Publisher<Int, Never>.sequence([1, 2, 3]).values.mergeMap(overlapping(counts, until: 3)))
        #expect(counts.withLock(\.peak) == 3)
        #expect(result.sorted() == [1, 2, 3])
    }

    @Test func mergeMapRespectsMaxConcurrent() async {
        let counts = Locked((active: 0, peak: 0))
        let result = await collect(
            Publisher<Int, Never>.sequence(1...6).values.mergeMap(maxConcurrent: 2, overlapping(counts, until: 2))
        )
        #expect(counts.withLock(\.peak) == 2)
        #expect(result.sorted() == [1, 2, 3, 4, 5, 6])
    }

    @Test func mergeMapWithANonPositiveBoundIsSequential() async {
        let counts = Locked((active: 0, peak: 0))
        let result = await collect(
            Publisher<Int, Never>.sequence([1, 2, 3]).values.mergeMap(maxConcurrent: 0, overlapping(counts, until: 2))
        )
        #expect(counts.withLock(\.peak) == 1)
        #expect(result == [1, 2, 3])
    }

    @Test func mergeMapOfAnEmptyStreamFinishesEmpty() async {
        let result = await collect(DeferredStream<Int>.empty().mergeMap { DeferredStream.pure($0) })
        #expect(result.isEmpty)
    }

    @Test func switchMapCancelsThePreviousInner() async {
        let received = Locked<[Int]>([])
        let upstream = stream { continuation in
            continuation.yield(1)
            await waitUntil { received.withLock { $0.contains(1) } }
            continuation.yield(2)
        }
        let result = await collect(
            upstream.switchMap { n in
                stream { continuation in
                    continuation.yield(n)
                    guard n == 1 else {
                        continuation.yield(20)
                        return
                    }
                    // Waits for the switch; a cancelled inner never gets to 100.
                    await waitUntil { Task.isCancelled }
                    guard !Task.isCancelled else { return }
                    continuation.yield(100)
                }
            },
            into: received
        )
        #expect(result == [1, 2, 20])
    }

    @Test func exhaustMapIgnoresElementsWhileAnInnerRuns() async {
        let received = Locked<[Int]>([])
        let release = Locked(false)
        let upstream = stream { continuation in
            continuation.yield(1)
            continuation.yield(2) // ignored: 1 is still running
            await Task.yield()
            continuation.yield(3) // ignored
            release.withLock { $0 = true }
            await waitUntil { received.withLock { $0.contains(1) } }
            for _ in 0..<50 {
                await Task.yield()
            } // lets inner 1 finish and free the slot
            continuation.yield(4) // accepted: nothing is running
        }
        let result = await collect(
            upstream.exhaustMap { n in
                stream { continuation in
                    await waitUntil { release.withLock { $0 } }
                    continuation.yield(n)
                }
            },
            into: received
        )
        #expect(result == [1, 4])
    }

    @Test func exhaustMapFinishesAfterTheRunningInner() async {
        let result = await collect(DeferredStream<Int>.pure(1).exhaustMap { n in
            Publisher<Int, Never>.sequence([n, n + 1]).values
        })
        #expect(result == [1, 2])
    }
}
