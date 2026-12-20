// SPDX-License-Identifier: Apache-2.0

import DataStructure
import ReactiveConcurrency

public extension Publisher {
    /// Prints each value into a chunk of output (bytes, text), one chunk per value, in order.
    ///
    /// The first value the printer refuses fails the stream. Pairs with
    /// ``parse(with:maxBuffered:)-(Parser<Input,E,A>,_)``: printing with a codec, then parsing the concatenated chunks with
    /// the same codec, gives the values back (the codec's round-trip law).
    /// - Parameter printer: Prints one value.
    /// - Returns: A publisher of the printed chunks.
    func print<Chunk: RangeReplaceableCollection & Sendable, E: Error, V: Sendable>(
        with printer: Printer<Chunk, E, Output, V>
    ) -> Publisher<Chunk, StreamPrintFailure<Failure, E>> {
        materialize().map { event in
            event.mapError(StreamPrintFailure.upstream).flatMap { value in
                let (result, chunk) = printer.run(value, appendingTo: Chunk())
                return result.map { _ in chunk }.mapError(StreamPrintFailure.print)
            }
        }
        .dematerialize()
    }

    /// Encodes each value with a codec's printer; see ``print(with:)-(Printer<Chunk,E,Output,V>)``.
    /// - Parameter codec: The codec whose printer writes each value.
    /// - Returns: A publisher of the encoded chunks.
    func print<Chunk: RangeReplaceableCollection & Sendable, E: Error>(
        with codec: Codec<Chunk, E, Output>
    ) -> Publisher<Chunk, StreamPrintFailure<Failure, E>> where Chunk.SubSequence == Chunk {
        print(with: codec.printer)
    }
}
