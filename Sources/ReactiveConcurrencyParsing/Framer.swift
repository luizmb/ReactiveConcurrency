// SPDX-License-Identifier: Apache-2.0

import DataStructure

/// Incremental framing: input arrives in chunks, values are parsed off the front of a buffer as
/// soon as they're complete, and what's left waits for the next chunk.
///
/// A pure value: `feed(_:)` and `finish()` are `mutating` transitions, so the framing rules are
/// testable without a stream. ``ReactiveConcurrency/Publisher/parse(with:maxBuffered:)-(Parser<Input,E,A>,_)`` drives one per subscription.
///
/// A failure on a partial buffer can mean "not enough input yet" or "this will never parse", and
/// nothing in a parser's failure tells the two apart. So a failure waits for more input, and only
/// fails the stream when the buffer outgrows `maxBuffered` or the stream ends.
public struct Framer<Input: RangeReplaceableCollection & Sendable, E: Error, A: Sendable>: Sendable
where Input.SubSequence == Input {
    /// What one transition produced: the values parsed, in order, and the failure that ends the
    /// stream, if any (after those values).
    public struct Step: Sendable {
        /// The values parsed off the buffer.
        public let values: [A]
        /// The failure that ends the stream, if any.
        public let failure: Failure?
    }

    /// Why framing failed.
    public enum Failure: Error, Sendable {
        /// The buffer doesn't parse.
        case parse(E)
        /// The parser succeeded without consuming input.
        case noProgress
    }

    /// The parser applied to the front of the buffer.
    public let parser: Parser<Input, E, A>
    /// How many elements may wait in the buffer before a failure to parse them is final.
    public let maxBuffered: Int
    /// Input received and not yet parsed.
    public private(set) var buffer: Input

    /// A framer with an empty buffer.
    /// - Parameters:
    ///   - parser: Parses one value off the front of the buffer. It must be self-delimiting: decide
    ///     where a value ends from the data (a terminator, a length or count prefix), not from the
    ///     end of the input, or a value can be cut at a chunk boundary.
    ///   - maxBuffered: How many elements may wait before a failure to parse them is final.
    public init(parser: Parser<Input, E, A>, maxBuffered: Int) {
        self.parser = parser
        self.maxBuffered = maxBuffered
        buffer = Input()
    }

    /// Appends a chunk and parses every complete value off the front of the buffer.
    /// - Parameter chunk: The input that arrived.
    /// - Returns: The values parsed, and the failure that ends the stream, if any.
    public mutating func feed<Chunk: Sequence>(_ chunk: Chunk) -> Step where Chunk.Element == Input.Element {
        // Rebuild the buffer rather than appending to the leftover slice: a slice keeps its whole
        // base alive, so the consumed input would never be freed.
        var next = Input()
        next.append(contentsOf: buffer)
        next.append(contentsOf: chunk)
        buffer = next
        return drain(final: false)
    }

    /// Parses what's left when the input ends. Input left that doesn't parse is a failure.
    /// - Returns: The values parsed, and the failure, if input is left that doesn't parse.
    public mutating func finish() -> Step {
        drain(final: true)
    }

    private mutating func drain(final: Bool) -> Step {
        var values: [A] = []
        while !buffer.isEmpty {
            var rest = buffer
            switch parser.parse(&rest) {
            case let .success(value):
                // A parser only consumes from the front, so progress is an advanced start index:
                // O(1), where comparing counts would be O(n) on `Substring` and make framing
                // quadratic.
                guard rest.startIndex != buffer.startIndex else { return Step(values: values, failure: .noProgress) }
                values.append(value)
                buffer = rest
            case let .failure(error):
                let isFinal = final || buffer.count > maxBuffered
                return Step(values: values, failure: isFinal ? .parse(error) : nil)
            }
        }
        return Step(values: values, failure: nil)
    }
}
