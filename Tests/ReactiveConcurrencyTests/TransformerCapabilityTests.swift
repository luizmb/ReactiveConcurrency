// SPDX-License-Identifier: Apache-2.0

// The stream stacks' capabilities from the capability table (#43): running, lifting, mtl,
// MonadError, Alternative, Bifunctor, Zip and hoist. Each template variant is exercised on at least
// one stack, with the laws where the capability has them.

import CoreFP
import CoreFPOperators
import DataStructure
@testable import ReactiveConcurrency
import ReactiveConcurrencyOperators
import ReactiveConcurrencyTransformers
import Testing

// Qualified: on Apple platforms FP declares Combine stacks with some of the same names.
private typealias RCReaderTPublisher<Env, E: Error, A: Sendable> = ReactiveConcurrencyTransformers.ReaderTPublisher<Env, E, A>
private typealias RCStatefulTPublisher<S, E: Error, A: Sendable> = ReactiveConcurrencyTransformers.StatefulTPublisher<S, E, A>
private typealias RCPublisherTResult<F: Error, E: Error, A: Sendable> = ReactiveConcurrencyTransformers.PublisherTResult<F, E, A>
private typealias RCPublisherTOptional<F: Error, A: Sendable> = ReactiveConcurrencyTransformers.PublisherTOptional<F, A>
private typealias RCPublisherTArray<F: Error, A: Sendable> = ReactiveConcurrencyTransformers.PublisherTArray<F, A>
private typealias RCPublisherTWriter<F: Error, W: Monoid, A: Sendable> = ReactiveConcurrencyTransformers.PublisherTWriter<F, W, A>
private typealias RCPublisherTStateful<F: Error, S, A: Sendable> = ReactiveConcurrencyTransformers.PublisherTStateful<F, S, A>
private typealias RCPublisherTValidation<F: Error, E: Semigroup, A: Sendable> =
    ReactiveConcurrencyTransformers.PublisherTValidation<F, E, A>
private typealias RCWriterTPublisher<W: Monoid, E: Error, A: Sendable> = ReactiveConcurrencyTransformers.WriterTPublisher<W, E, A>

private enum Boom: Error, Equatable { case boom, other }

private func values<A: Sendable>(_ publisher: Publisher<A, Never>) async -> [A] {
    var out: [A] = []
    for await event in publisher._stream.factory() {
        if case let .success(value) = event { out.append(value) }
    }
    return out
}

private func events<A: Sendable, E: Error>(_ publisher: Publisher<A, E>) async -> [Result<A, E>] {
    var out: [Result<A, E>] = []
    for await event in publisher._stream.factory() {
        out.append(event)
    }
    return out
}

private func values<A: Sendable>(_ stream: DeferredStream<A>) async -> [A] {
    var out: [A] = []
    for await value in stream {
        out.append(value)
    }
    return out
}

private func publisher<A: Sendable>(_ xs: [A]) -> Publisher<A, Never> { .sequence(xs) }

// MARK: - Running

@Suite(.timeLimit(.minutes(1))) struct TransformerRunningTests {
    @Test func readerStacksRunAndContramap() async {
        let stack = RCReaderTPublisher<Int, Never, Int> { env in publisher([env, env + 1]) }
        #expect(await values(stack.run(10)) == [10, 11])
        #expect(await values(stack(20)) == [20, 21])
        let global = stack.contramap { (text: String) in text.count }
        #expect(await values(global.run("abc")) == [3, 4])
        #expect(await values(RCReaderTPublisher<Int, Never, Int>.contramap { (text: String) in text.count }(stack).run("ab")) == [2, 3])
    }

    @Test func statefulStacksRunEvalExec() async {
        let stack = StatefulTDeferredTask<Int, Int> { state in
            state += 1
            let seen = state
            return DeferredTask { seen * 10 }
        }
        let (task, final) = stack.run(4)
        #expect(await task.run() == 50)
        #expect(final == 5)
        #expect(await stack.eval(1).run() == 20)
        #expect(stack.exec(1) == 2)
    }

    @Test func writerStacksRun() async {
        let stack = WriterTDeferredTask<[String], Int>(DeferredTask { 7 }, log: ["seven"])
        let (task, log) = stack.run()
        #expect(await task.run() == 7)
        #expect(log == ["seven"])
    }
}

// MARK: - Lifting one layer (MonadTrans)

@Suite(.timeLimit(.minutes(1))) struct TransformerLiftingTests {
    private typealias T = DeferredTaskTResult<Boom, Int>

    @Test func liftOuterPreservesPure() async {
        #expect(await T.liftOuter(.pure(3)).rawValue.run() == T.pure(3).rawValue.run())
    }

    @Test func liftOuterPreservesBind() async {
        let m = DeferredTask { 3 }
        let f: @Sendable (Int) -> DeferredTask<Int> = { n in DeferredTask { n * 2 } }
        let lhs = T.liftOuter(m.flatMap(f))
        let rhs = T.liftOuter(m).flatMap { T.liftOuter(f($0)) }
        #expect(await lhs.rawValue.run() == rhs.rawValue.run())
    }

    @Test func liftInnerWrapsWithOuterPure() async {
        #expect(await T.liftInner(.failure(.boom)).rawValue.run() == .failure(.boom))
        let reader = RCReaderTPublisher<Int, Never, Int>.liftInner(publisher([1, 2]))
        #expect(await values(reader.run(99)) == [1, 2]) // ignores the environment
    }

    @Test func liftOuterOverAStream() async {
        let stack = RCPublisherTOptional<Never, Int>.liftOuter(publisher([1, 2]))
        #expect(await values(stack.rawValue) == [1, 2])
    }
}

// MARK: - hoist (MFunctor)

@Suite(.timeLimit(.minutes(1))) struct TransformerHoistTests {
    @Test func hoistInnerChangesTheInnerLayer() async {
        let results = RCPublisherTResult<Never, Boom, Int>(publisher([.success(1), .failure(.boom), .success(3)]))
        let optionals = results.hoistInner { try? $0.get() }.publisherT
        #expect(await values(optionals.rawValue) == [1, nil, 3])
    }

    @Test func hoistInnerOnAReaderStack() async {
        let stack = ReaderTDeferredTask<Int, Int> { env in DeferredTask { env * 2 } }
        let streamed = stack.hoistInner { task in
            DeferredStream<Int> {
                AsyncStream { continuation in
                    Task {
                        continuation.yield(await task.run())
                        continuation.finish()
                    }
                }
            }
        }
        #expect(await values(streamed.run(5)) == [10])
    }
}

// MARK: - MonadReader

@Suite(.timeLimit(.minutes(1))) struct TransformerMonadReaderTests {
    private typealias T = ReaderTDeferredTask<Int, Int>

    @Test func asksLocalAsk() async {
        #expect(await T.asks { $0 * 3 }.run(2).run() == 6)
        #expect(await T.ask.local { $0 + 1 }.run(2).run() == 3)
        // local over asks: asks (f . g) == local g (asks f)
        #expect(await T.asks { $0 * 3 }.local { $0 + 1 }.run(2).run() == T.asks { ($0 + 1) * 3 }.run(2).run())
    }
}

// MARK: - MonadState

@Suite(.timeLimit(.minutes(1))) struct TransformerMonadStateTests {
    @Test func getPutModifyGetsState() async {
        typealias T = RCStatefulTPublisher<Int, Never, Int>
        let (got, afterGet) = T.get.run(5)
        #expect(await values(got) == [5])
        #expect(afterGet == 5)
        #expect(RCStatefulTPublisher<Int, Never, Void>.put(9).exec(5) == 9)
        #expect(RCStatefulTPublisher<Int, Never, Void>.modify { $0 * 2 }.exec(5) == 10)
        #expect(await values(T.gets { $0 + 1 }.eval(5)) == [6])
        let (counted, next) = T.state { ($0 * 10, $0 + 1) }.run(4)
        #expect(await values(counted) == [40])
        #expect(next == 5)
    }

    @Test func putThenGetSeesTheNewState() async {
        let program = RCStatefulTPublisher<Int, Never, Void>.put(3).seqRight(RCStatefulTPublisher<Int, Never, Int>.get)
        #expect(await values(program.eval(0)) == [3])
    }
}

// MARK: - MonadWriter

@Suite(.timeLimit(.minutes(1))) struct TransformerMonadWriterTests {
    private typealias T = RCPublisherTWriter<Never, [String], Int>

    @Test func tellListenCensor() async {
        let told = RCPublisherTWriter<Never, [String], Void>.tell(["hi"])
        #expect(await values(told.rawValue).map(\.log) == [["hi"]])
        let stack = T(publisher([Writer(1, ["a"]), Writer(2, ["b"])]))
        let listened = await values(stack.listen().rawValue).map(\.value)
        #expect(listened.map(\.0) == [1, 2])
        #expect(listened.map(\.1) == [["a"], ["b"]])
        #expect(await values(stack.censor { $0.map { $0.uppercased() } }.rawValue).map(\.log) == [["A"], ["B"]])
    }
}

// MARK: - MonadError

@Suite(.timeLimit(.minutes(1))) struct TransformerMonadErrorTests {
    private typealias T = DeferredTaskTResult<Boom, Int>

    @Test func catchErrorOfThrowErrorIsTheHandler() async {
        let handler: @Sendable (Boom) -> T = { _ in .pure(42) }
        #expect(await T.throwError(.boom).catchError(handler).rawValue.run() == handler(.boom).rawValue.run())
    }

    @Test func catchErrorOfPureIsPure() async {
        #expect(await T.pure(1).catchError { _ in .pure(42) }.rawValue.run() == .success(1))
    }

    @Test func throwErrorShortCircuitsBind() async {
        #expect(await T.throwError(.boom).flatMap { .pure($0 + 1) }.rawValue.run() == .failure(.boom))
    }

    @Test func optionalInnerOnAStream() async {
        typealias P = RCPublisherTOptional<Never, Int>
        let stack = P(publisher([1, nil, 3])).catchError { P.pure(0) }
        #expect(await values(stack.rawValue) == [1, 0, 3])
        #expect(await values(P.throwError().rawValue) == [nil])
    }

    @Test func eitherInnerOnADeferredStream() async {
        typealias D = DeferredStreamTEither<String, Int>
        let stack = D(DeferredStream.pure(.left("bad"))).catchError { D.pure($0.count) }
        #expect(await values(stack.rawValue).map(\.right) == [3])
    }

    @Test func publisherInnerOnAReader() async {
        typealias R = RCReaderTPublisher<Int, Boom, Int>
        let failing = R.throwError(.boom)
        #expect(await events(failing.run(0)) == [.failure(.boom)])
        let recovered = failing.catchError { _ in R.asks { $0 * 2 } }
        #expect(await events(recovered.run(21)) == [.success(42)])
    }
}

// MARK: - Error side

@Suite(.timeLimit(.minutes(1))) struct TransformerErrorSideTests {
    @Test func mapErrorAndMapLeft() async {
        let results = RCPublisherTResult<Never, Boom, Int>(publisher([.success(1), .failure(.boom)]))
        #expect(await values(results.mapError { "\($0)" }.rawValue) == [.success(1), .failure("boom")])
        let either = DeferredTaskTEither<Int, String>(DeferredTask { .left(2) }).mapLeft { $0 * 10 }
        #expect(await either.rawValue.run().left == 20)
        let validation = DeferredStreamTValidation<[String], Int>(DeferredStream.pure(.failure(["x"]))).mapError { $0 + ["y"] }
        #expect(await values(validation.rawValue).first?.failure == ["x", "y"])
        let reader = RCReaderTPublisher<Int, Boom, Int>.throwError(.boom).mapError { _ in Boom.other }
        #expect(await events(reader.run(0)) == [.failure(.other)])
    }
}

extension String: @retroactive Error {}

// MARK: - Bifunctor

@Suite(.timeLimit(.minutes(1))) struct TransformerBifunctorTests {
    @Test func bimapInEachInnerTypesOrder() async {
        let result = DeferredTaskTResult<Boom, Int>.throwError(.boom).bimap({ $0 + 1 }, { "\($0)" })
        #expect(await result.rawValue.run() == .failure("boom"))
        let either = DeferredTaskTEither<Int, Int>.pure(2).bimap({ $0 * 10 }, { $0 + 1 })
        #expect(await either.rawValue.run().right == 3)
        let validation = RCPublisherTValidation<Never, [String], Int>.pure(1).bimap({ $0 + ["e"] }, { $0 * 2 })
        #expect(await values(validation.rawValue).first?.success == 2)
        let reader = RCReaderTPublisher<Int, Boom, Int>.throwError(.boom).bimap({ $0 + 1 }, { _ in Boom.other })
        #expect(await events(reader.run(0)) == [.failure(.other)])
    }

    @Test func bimapWithIdentitiesIsIdentity() async {
        let stack = RCPublisherTResult<Never, Boom, Int>(publisher([.success(1), .failure(.boom)]))
        #expect(await values(stack.bimap({ $0 }, { $0 }).rawValue) == values(stack.rawValue))
    }
}

// MARK: - Alternative

@Suite(.timeLimit(.minutes(1))) struct TransformerAlternativeTests {
    @Test func throughTheInnerLayerLeftWinsAndRhsIsNotBuilt() async {
        typealias T = DeferredTaskTOptional<Int>
        let built = Locked(false)
        let stack = T.alt(.pure(1), { built.withLock { $0 = true }; return T.pure(2) }())
        #expect(await stack.rawValue.run() == 1)
        #expect(built.withLock { $0 } == false)
        #expect(await T.alt(T.empty, .pure(2)).rawValue.run() == 2)
        #expect(await T.alt(.pure(1), T.empty).rawValue.run() == 1)
    }

    @Test func throughTheInnerLayerPerElementOfAStream() async {
        typealias D = DeferredStreamTResult<Boom, Int>
        let lhs = D(DeferredStream { AsyncStream { c in c.yield(.success(1)); c.yield(.failure(.boom)); c.finish() } })
        let stack = D.alt(lhs, .pure(9))
        #expect(await values(stack.rawValue) == [.success(1), .success(9)])
    }

    @Test func throughTheOuterStreamIsConcat() async {
        typealias P = RCPublisherTArray<Never, Int>
        let lhs = P(publisher([[1], [2]]))
        let rhs = P(publisher([[3]]))
        #expect(await values(P.alt(lhs, rhs).rawValue) == [[1], [2], [3]])
        #expect(await values(P.alt(P.empty, rhs).rawValue) == [[3]])
        #expect(await values(P.alt(lhs, P.empty).rawValue) == [[1], [2]])
    }

    @Test func outerConcatIsAssociative() async {
        typealias P = RCPublisherTStateful<Never, Int, Int>
        let (a, b, c) = (P.pure(1), P.pure(2), P.pure(3))
        let lhs = P.alt(P.alt(a, b), c)
        let rhs = P.alt(a, P.alt(b, c))
        let run: @Sendable (P) async -> [Int] = { await values($0.rawValue).map { $0.run(0).value } }
        #expect(await run(lhs) == run(rhs))
        #expect(await run(lhs) == [1, 2, 3])
    }

    @Test func pointwiseThroughAReaderOverAStream() async {
        typealias R = RCReaderTPublisher<Int, Never, Int>
        let stack = R.alt(R { publisher([$0]) }, R { publisher([$0 * 10]) })
        #expect(await values(stack.run(2)) == [2, 20])
        #expect(await values(R.alt(R.empty, R.pure(1)).run(0)) == [1])
    }

    @Test func operatorDelegatesToAlt() async {
        typealias T = DeferredTaskTResult<Boom, Int>
        #expect(await (T.throwError(.boom) <|> T.pure(5)).rawValue.run() == .success(5))
        typealias P = RCPublisherTArray<Never, Int>
        #expect(await values((P(publisher([[1]])) <|> P(publisher([[2]]))).rawValue) == [[1], [2]])
    }
}

// MARK: - Zip

@Suite(.timeLimit(.minutes(1))) struct TransformerZipTests {
    @Test func streamOuterZipIsPositional() async {
        let lhs = RCPublisherTResult<Never, Boom, Int>(publisher([.success(1), .success(2), .success(3)]))
        let rhs = RCPublisherTResult<Never, Boom, String>(publisher([.success("a"), .failure(.boom)]))
        let zipped = await values(lhs.zip(rhs).rawValue)
        #expect(zipped.count == 2) // truncates to the shorter side
        #expect((try? zipped[0].get())?.0 == 1)
        #expect((try? zipped[0].get())?.1 == "a")
        #expect(zipped[1].failure == .boom)
    }

    @Test func zipDiffersFromTheCartesianApply() async {
        typealias D = DeferredStreamTOptional<Int>
        let lhs = D(DeferredStream { AsyncStream { c in c.yield(1); c.yield(2); c.finish() } })
        let rhs = D(DeferredStream { AsyncStream { c in c.yield(10); c.yield(20); c.finish() } })
        #expect(await values(lhs.zipWith(rhs, +).rawValue) == [11, 22])
        #expect(await values(D.liftA2(+)(lhs, rhs).rawValue) == [11, 21, 12, 22])
    }

    @Test func innerStreamZipIsPositionalAndThreadsTheOuterLayer() async {
        typealias W = RCWriterTPublisher<[String], Never, Int>
        let lhs = W(publisher([1, 2, 3]), log: ["l"])
        let rhs = W(publisher([10, 20]), log: ["r"])
        let (stream, log) = lhs.zipWith(rhs, +).run()
        #expect(await values(stream) == [11, 22])
        #expect(log == ["l", "r"])
    }

    @Test func taskOuterZipPairsTheValues() async {
        let zipped = DeferredTaskTOptional<Int>.pure(1).zip(.pure("a"))
        let pair = await zipped.rawValue.run()
        #expect(pair?.0 == 1)
        #expect(pair?.1 == "a")
        #expect(await DeferredTaskTOptional<Int>.throwError().zip(DeferredTaskTOptional<String>.pure("a")).rawValue.run() == nil)
    }
}

// MARK: - New stacks

@Suite(.timeLimit(.minutes(1))) struct NewStreamStackTests {
    @Test func writerOverATaskCombinesLogsInApply() async {
        typealias W = WriterTDeferredTask<[String], Int>
        let ff = WriterTDeferredTask<[String], @Sendable (Int) -> Int>(DeferredTask { { $0 + 1 } }, log: ["f"])
        let (task, log) = W.apply(ff, W(DeferredTask { 1 }, log: ["a"])).run()
        #expect(await task.run() == 2)
        #expect(log == ["f", "a"])
    }

    @Test func streamOfStatefulThreadsStateThroughEachPair() async {
        typealias P = RCPublisherTStateful<Never, Int, Int>
        let step = P(publisher([Stateful { s in s += 1; return s }]))
        let pairs = await values(step.zip(step).rawValue).map { $0.run(0) }
        #expect(pairs.map(\.value.0) == [1])
        #expect(pairs.map(\.value.1) == [2]) // state threads left to right
        #expect(pairs.map(\.state) == [2])
    }

    @Test func liftingPropertiesBuildTheNewStacks() async {
        let writer = Writer(DeferredStream<Int>.pure(1), ["log"]).writerT
        #expect(await values(writer.run().value) == [1])
        let stateful = DeferredTask { Stateful<Int, Int> { s in s } }.deferredTaskT
        #expect(await stateful.rawValue.run().run(7).value == 7)
    }
}
