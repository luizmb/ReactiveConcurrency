// SPDX-License-Identifier: Apache-2.0

import CoreFP
import DataStructure
import ReactiveConcurrency
import ReactiveConcurrencyParsing
import Testing

private typealias TextError = ParseError<Substring.Index>
private typealias P<A: Sendable> = StringParser<A, TextError>
private typealias ByteError = ParseError<Int>
private typealias B<A: Sendable> = ByteParser<A, ByteError>

private enum Boom: Error, Equatable { case boom }

/// One line, up to and including its newline: self-delimiting.
private let line: P<String> = P<Substring>.prefix(while: { $0 != "\n" })
    .map(String.init)
    .seqLeft(P<Void>.literal("\n"))

/// A frame of bytes prefixed by its length in one byte.
private let frame: B<[UInt8]> = B<ArraySlice<UInt8>>.prefix(1).flatMap { header in
    B<ArraySlice<UInt8>>.prefix(Int(header.first ?? 0)).map(Array.init)
}

private func events<A, F>(_ publisher: Publisher<A, F>) async -> [Result<A, F>] {
    await publisher.materialize().collect().firstResultTask().run().map { $0.get() } ?? []
}

private func collect<A>(_ stream: DeferredStream<A>) async -> [A] {
    var all: [A] = []
    for await element in stream {
        all.append(element)
    }
    return all
}

private func isParse<U, E>(_ failure: StreamParseFailure<U, E>) -> Bool {
    if case .parse = failure { true } else { false }
}

@Suite(.timeLimit(.minutes(1)))
struct FramerTests {
    @Test func valueSplitAcrossChunksWaitsForTheRest() {
        var framer = Framer(parser: line, maxBuffered: 100)
        #expect(framer.feed("ab").values.isEmpty)
        #expect(framer.feed("c\nde").values == ["abc"])
        #expect(framer.buffer == "de")
        #expect(framer.feed("f\n").values == ["def"])
        #expect(framer.finish().failure == nil)
    }

    @Test func severalValuesInOneChunk() {
        var framer = Framer(parser: line, maxBuffered: 100)
        let step = framer.feed("a\nb\nc")
        #expect(step.values == ["a", "b"])
        #expect(step.failure == nil)
        #expect(framer.buffer == "c")
    }

    @Test func leftoverThatDoesNotParseFailsAtTheEnd() {
        var framer = Framer(parser: line, maxBuffered: 100)
        _ = framer.feed("a\nunterminated")
        let step = framer.finish()
        #expect(step.values.isEmpty)
        guard case .parse? = step.failure else {
            Issue.record("expected a parse failure, got \(String(describing: step.failure))")
            return
        }
    }

    @Test func failureIsFinalOnlyPastMaxBuffered() {
        var framer = Framer(parser: line, maxBuffered: 4)
        #expect(framer.feed("abcd").failure == nil)
        guard case .parse? = framer.feed("e").failure else {
            Issue.record("a buffer past maxBuffered that doesn't parse should fail")
            return
        }
    }

    @Test func parserThatConsumesNothingFailsInsteadOfLooping() {
        var framer = Framer(parser: P<Int>.pure(1), maxBuffered: 100)
        guard case .noProgress? = framer.feed("x").failure else {
            Issue.record("expected noProgress")
            return
        }
    }

    @Test func lengthPrefixedBytesFrameAcrossChunks() {
        var framer = Framer(parser: frame, maxBuffered: 100)
        #expect(framer.feed([3, 0xA]).values.isEmpty)
        #expect(framer.feed([0xB, 0xC, 1]).values == [[0xA, 0xB, 0xC]])
        #expect(framer.feed([0xD, 0]).values == [[0xD], []])
        #expect(framer.finish().failure == nil)
    }
}

@Suite(.timeLimit(.minutes(1)))
struct PublisherParseTests {
    @Test func parsesChunksIntoValues() async {
        let chunks = Publisher<String, Never>.sequence(["he", "llo\nwor", "ld\n", "!\n"])
        let result = await events(chunks.parse(with: line))
        #expect(result == [.success("hello"), .success("world"), .success("!")])
    }

    @Test func valuesBeforeABadTailArriveThenTheParseFailure() async {
        let chunks = Publisher<String, Never>.sequence(["one\ntw", "o"])
        let result = await events(chunks.parse(with: line))
        #expect(result.count == 2)
        #expect((try? result.first?.get()) == "one")
        guard case let .failure(failure)? = result.last else { return }
        #expect(isParse(failure))
    }

    @Test func upstreamFailureEndsTheStreamAfterTheValuesSoFar() async {
        let chunks = Publisher<String, Boom> { continuation throws(Boom) in
            continuation.yield("a\nb")
            throw .boom
        }
        let result = await events(chunks.parse(with: line))
        #expect(result == [.success("a"), .failure(.upstream(.boom))])
    }

    @Test func emptyUpstreamParsesNothing() async {
        let result = await events(Publisher<String, Never>.sequence([]).parse(with: line))
        #expect(result.isEmpty)
    }
}

@Suite(.timeLimit(.minutes(1)))
struct PublisherPrintTests {
    private let digit = Codec<Substring, TextError, Character>.digit

    @Test func printsOneChunkPerValue() async {
        let result = await events(Publisher<Character, Never>.sequence(["1", "2", "3"]).print(with: digit))
        #expect(result == [.success("1"), .success("2"), .success("3")])
    }

    @Test func printedChunksParseBackToTheValues() async {
        let values: [Character] = ["4", "0", "2"]
        let roundTrip = Publisher<Character, Never>.sequence(values)
            .print(with: digit)
            .mapError { _ in Boom.boom }
            .parse(with: digit)
        let result = await events(roundTrip)
        #expect(result == values.map(Result.success))
    }

    @Test func aValueThePrinterRefusesFailsTheStream() async {
        let result = await events(Publisher<Character, Never>.sequence(["1", "x", "2"]).print(with: digit))
        #expect(result.count == 2)
        #expect((try? result.first?.get()) == "1")
        guard case .failure(.print)? = result.last else {
            Issue.record("expected a print failure, got \(String(describing: result.last))")
            return
        }
    }
}

@Suite(.timeLimit(.minutes(1)))
struct DeferredStreamParseTests {
    @Test func parsesAndEndsWithTheFailureAsAnElement() async {
        let stream = Publisher<String, Never>.sequence(["x\ny"]).values.parse(with: line)
        let result = await collect(stream)
        #expect(result.count == 2)
        #expect((try? result.first?.get()) == "x")
        guard case let .failure(failure)? = result.last else { return }
        #expect(isParse(failure))
    }

    @Test func printsElements() async {
        let stream = Publisher<Character, Never>.sequence(["7", "8"]).values
            .print(with: Codec<Substring, TextError, Character>.digit)
        let result = await collect(stream)
        #expect(result == [.success("7"), .success("8")])
    }
}
