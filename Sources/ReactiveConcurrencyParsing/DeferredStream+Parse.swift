// SPDX-License-Identifier: Apache-2.0

import DataStructure
import ReactiveConcurrency

public extension DeferredStream where Element: Sequence {
    /// Parses a stream of chunks into a stream of values; see ``Publisher/parse(with:maxBuffered:)-(Parser<Input,E,A>,_)``.
    /// A `DeferredStream` has no failure channel, so the failure that ends the stream arrives as a
    /// last `.failure` element.
    /// - Parameters:
    ///   - parser: Parses one value off the front of the buffered input.
    ///   - maxBuffered: How many elements may wait before a failure to parse them is final.
    /// - Returns: The parsed values, ending with a `.failure` if parsing failed.
    func parse<Input: RangeReplaceableCollection & Sendable, E: Error, A: Sendable>(
        with parser: Parser<Input, E, A>,
        maxBuffered: Int = 65_536
    ) -> DeferredStream<Result<A, StreamParseFailure<Never, E>>>
    where Input.SubSequence == Input, Input.Element == Element.Element {
        eraseToPublisher().parse(with: parser, maxBuffered: maxBuffered).results
    }

    /// Decodes a stream of chunks with a codec's parser; see ``parse(with:maxBuffered:)``.
    /// - Parameters:
    ///   - codec: The codec whose parser reads each value.
    ///   - maxBuffered: How many elements may wait before a failure to parse them is final.
    /// - Returns: The decoded values, ending with a `.failure` if parsing failed.
    func parse<Input: RangeReplaceableCollection & Sendable, E: Error, A: Sendable>(
        with codec: Codec<Input, E, A>,
        maxBuffered: Int = 65_536
    ) -> DeferredStream<Result<A, StreamParseFailure<Never, E>>>
    where Input.SubSequence == Input, Input.Element == Element.Element {
        parse(with: codec.parser, maxBuffered: maxBuffered)
    }
}

public extension DeferredStream {
    /// Prints each element into a chunk of output; see ``Publisher/print(with:)-(Printer<Chunk,E,Output,V>)``. The first element
    /// the printer refuses ends the stream as a last `.failure` element.
    /// - Parameter printer: Prints one element.
    /// - Returns: The printed chunks, ending with a `.failure` if printing failed.
    func print<Chunk: RangeReplaceableCollection & Sendable, E: Error, V: Sendable>(
        with printer: Printer<Chunk, E, Element, V>
    ) -> DeferredStream<Result<Chunk, StreamPrintFailure<Never, E>>> {
        eraseToPublisher().print(with: printer).results
    }

    /// Encodes each element with a codec's printer; see ``print(with:)``.
    /// - Parameter codec: The codec whose printer writes each element.
    /// - Returns: The encoded chunks, ending with a `.failure` if printing failed.
    func print<Chunk: RangeReplaceableCollection & Sendable, E: Error>(
        with codec: Codec<Chunk, E, Element>
    ) -> DeferredStream<Result<Chunk, StreamPrintFailure<Never, E>>> where Chunk.SubSequence == Chunk {
        print(with: codec.printer)
    }
}
