// SPDX-License-Identifier: Apache-2.0

@testable import ReactiveConcurrency
import Testing

private enum Boom: Error, Equatable { case boom }

/// Lets other tasks run without sleeping a fixed amount.
private func spin(_ times: Int) async {
    for _ in 0..<times {
        await Task.yield()
    }
}

/// Every event of a publisher, the failure included, in order.
private func events<A: Sendable>(_ publisher: Publisher<A, Boom>) async -> [Result<A, Boom>] {
    var out: [Result<A, Boom>] = []
    for await event in publisher._stream.factory() {
        out.append(event)
    }
    return out
}

/// The values of `xs`, as a publisher that can fail with `Boom`.
private func failable<A: Sendable>(_ xs: [A]) -> Publisher<A, Boom> {
    Publisher<A, Never>.sequence(xs).setFailureType(to: Boom.self)
}

/// An inner publisher that takes `delay` yields before emitting `values`.
private func slow(_ values: [Int], delay: Int) -> Publisher<Int, Never> {
    Publisher { continuation in
        await spin(delay)
        values.forEach { continuation.yield($0) }
    }
}

// #41: flatMap is the lawful bind (ordered concat) on Publisher; the concurrent flattenings are
// mergeMap, switchMap and exhaustMap.
@Suite(.timeLimit(.minutes(1))) struct FlattenSemanticsTests {
    @Test func flatMapKeepsSourceOrderWhenLaterInnersAreFaster() async {
        let result = await Publisher<Int, Never>.sequence([1, 2, 3])
            .flatMap { n in slow([n * 10, n * 10 + 1], delay: (4 - n) * 50) }
            .collect()
            .firstResultTask()
            .run()
        #expect((try? result?.get()) == [10, 11, 20, 21, 30, 31])
    }

    // The BusDriver bug: collapsing one-element inners must not reorder them.
    @Test func flatMapRightIdentityHoldsForManyOneElementInners() async {
        let source = Array(0..<300)
        let result = await Publisher<Int, Never>.sequence(source)
            .flatMap { .just($0) }
            .collect()
            .firstResultTask()
            .run()
        #expect((try? result?.get()) == source)
    }

    @Test func flatMapRunsOneInnerAtATime() async {
        let counts = Locked((active: 0, peak: 0))
        _ = await Publisher<Int, Never>.sequence(1...5)
            .flatMap { n in
                Publisher<Int, Never> { continuation in
                    counts.withLock { $0.active += 1; $0.peak = max($0.peak, $0.active) }
                    await spin(20)
                    counts.withLock { $0.active -= 1 }
                    continuation.yield(n)
                }
            }
            .collect()
            .firstResultTask()
            .run()
        #expect(counts.withLock(\.peak) == 1)
    }

    @Test func flatMapEndsAtTheFirstInnerFailure() async {
        let result = await events(
            failable([1, 2, 3])
                .flatMap { n in n == 2 ? .fail(.boom) : failable([n, n]) }
        )
        #expect(result == [.success(1), .success(1), .failure(Boom.boom)])
    }

    @Test func flatMapEndsAtAnUpstreamFailure() async {
        let result = await events(
            failable([1]).append(.fail(.boom))
                .flatMap { .just($0 * 10) }
        )
        #expect(result == [.success(10), .failure(Boom.boom)])
    }

    @Test func switchMapCancelsThePreviousInner() async {
        let upstream = PassthroughSubject<Int, Never>()
        let values = Collector<Int>()
        let sub = upstream.eraseToPublisher()
            .switchMap { n in
                Publisher<Int, Never> { continuation in
                    continuation.yield(n)
                    while !continuation.isCancelled {
                        await Task.yield()
                    }
                    continuation.yield(n * 100) // never reached for a switched-away inner
                }
            }
            .sink { values.append($0) }
        await spin(20)
        upstream.send(1)
        for _ in 0..<500 where values.values.isEmpty {
            await Task.yield()
        }
        upstream.send(2)
        for _ in 0..<500 where values.values.count < 2 {
            await Task.yield()
        }
        await spin(50)
        #expect(values.values == [1, 2])
        sub.cancel()
    }

    @Test func exhaustMapIgnoresElementsWhileAnInnerRuns() async {
        let upstream = PassthroughSubject<Int, Never>()
        let release = Locked(false)
        let values = Collector<Int>()
        let sub = upstream.eraseToPublisher()
            .exhaustMap { n in
                Publisher<Int, Never> { continuation in
                    while !release.withLock({ $0 }), !continuation.isCancelled {
                        await Task.yield()
                    }
                    continuation.yield(n)
                }
            }
            .sink { values.append($0) }
        await spin(20)
        upstream.send(1)
        await spin(20)
        upstream.send(2) // ignored: 1 is still running
        upstream.send(3) // ignored
        await spin(20)
        release.withLock { $0 = true }
        for _ in 0..<500 where values.values.isEmpty {
            await Task.yield()
        }
        await spin(50)
        upstream.send(4) // accepted: nothing is running
        for _ in 0..<500 where values.values.count < 2 {
            await Task.yield()
        }
        #expect(values.values == [1, 4])
        sub.cancel()
    }

    @Test func exhaustMapFinishesAfterTheRunningInner() async {
        let result = await events(
            failable([1])
                .exhaustMap { n in failable([n, n + 1]) }
        )
        #expect(result == [.success(1), .success(2)])
    }

    @Test func mergeMapStillMerges() async {
        let result = await Publisher<Int, Never>.sequence([1, 2])
            .mergeMap { n in slow([n], delay: n == 1 ? 200 : 0) }
            .collect()
            .firstResultTask()
            .run()
        #expect((try? result?.get())?.sorted() == [1, 2])
    }
}

@Suite(.timeLimit(.minutes(1))) struct MaterializeTests {
    @Test func materializeMovesTheFailureIntoTheValues() async {
        let result = await failable([1, 2]).append(.fail(.boom))
            .materialize()
            .collect()
            .firstResultTask()
            .run()
        let expected: [Result<Int, Boom>] = [.success(1), .success(2), .failure(.boom)]
        #expect((try? result?.get()) == expected)
    }

    @Test func dematerializeStopsAtTheFirstFailure() async {
        let source: [Result<Int, Boom>] = [.success(1), .failure(.boom), .success(2)]
        let result = await events(Publisher<Result<Int, Boom>, Never>.sequence(source).dematerialize())
        #expect(result == [.success(1), .failure(.boom)])
    }

    @Test func dematerializeKeepsOrder() async {
        let source = (0..<300).map { Result<Int, Boom>.success($0) }
        let result = await events(Publisher<Result<Int, Boom>, Never>.sequence(source).dematerialize())
        #expect(result == source)
    }

    @Test func materializeThenDematerializeIsIdentity() async {
        let original = failable([1, 2, 3]).append(.fail(.boom))
        #expect(await events(original.materialize().dematerialize()) == events(original))
    }
}
