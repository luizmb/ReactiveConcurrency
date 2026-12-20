// SPDX-License-Identifier: Apache-2.0

import DataStructure
import ReactiveConcurrency

public extension Publisher where Output: Sequence {
    /// Parses a stream of chunks (bytes, characters) into a stream of values, framing them
    /// incrementally: each value is emitted as soon as it has arrived in full, and a value split
    /// across chunks waits for the rest.
    ///
    /// The parser must be self-delimiting: it decides where a value ends from the data (a
    /// terminator such as a newline, a length or count prefix), never from the end of the input,
    /// or a value can be cut at a chunk boundary. A failure means "wait for more input" until the
    /// buffer outgrows `maxBuffered`, or the stream ends with input left that doesn't parse; then
    /// the stream fails with the parse error. Failure positions are relative to the buffer.
    ///
    /// ```swift
    /// typealias P<A: Sendable> = StringParser<A, ParseError<Substring.Index>>
    /// let line = P<Substring>.prefix(while: { $0 != "\n" })
    ///     .map(String.init)
    ///     .seqLeft(P<Void>.literal("\n"))   // the line, then its newline
    /// chunks.parse(with: line)   // chunks: Publisher<String, F> → Publisher<String, StreamParseFailure<F, ParseError<…>>>
    /// ```
    /// - Parameters:
    ///   - parser: Parses one value off the front of the buffered input.
    ///   - maxBuffered: How many elements may wait before a failure to parse them is final.
    /// - Returns: A publisher of the parsed values.
    func parse<Input: RangeReplaceableCollection & Sendable, E: Error, A: Sendable>(
        with parser: Parser<Input, E, A>,
        maxBuffered: Int = 65_536
    ) -> Publisher<A, StreamParseFailure<Failure, E>> where Input.SubSequence == Input, Input.Element == Output.Element {
        let events = materialize()
        return Publisher<A, StreamParseFailure<Failure, E>> { continuation throws(StreamParseFailure<Failure, E>) in
            var framer = Framer(parser: parser, maxBuffered: maxBuffered)
            for await event in events.values {
                switch event {
                case let .success(chunk):
                    try emit(framer.feed(chunk), to: continuation)
                case let .failure(error):
                    throw .upstream(error)
                }
            }
            try emit(framer.finish(), to: continuation)
        }
    }

    /// Decodes a stream of chunks with a codec's parser; see ``parse(with:maxBuffered:)``.
    /// - Parameters:
    ///   - codec: The codec whose parser reads each value.
    ///   - maxBuffered: How many elements may wait before a failure to parse them is final.
    /// - Returns: A publisher of the decoded values.
    func parse<Input: RangeReplaceableCollection & Sendable, E: Error, A: Sendable>(
        with codec: Codec<Input, E, A>,
        maxBuffered: Int = 65_536
    ) -> Publisher<A, StreamParseFailure<Failure, E>> where Input.SubSequence == Input, Input.Element == Output.Element {
        parse(with: codec.parser, maxBuffered: maxBuffered)
    }
}

/// Yields a framing step's values, then throws its failure, if any.
private func emit<Input, E, A, Upstream: Error>(
    _ step: Framer<Input, E, A>.Step,
    to continuation: Publisher<A, StreamParseFailure<Upstream, E>>.Continuation
) throws(StreamParseFailure<Upstream, E>) {
    continuation.yieldAll(step.values)
    switch step.failure {
    case .none: break
    case let .parse(error): throw .parse(error)
    case .noProgress: throw .noProgress
    }
}
