# ``ReactiveConcurrencyParsing``

Parse a stream of bytes or text into values, and print values back into chunks, with FP's `Parser`,
`Printer` and `Codec`.

## Overview

Bytes and text arrive in chunks that don't respect value boundaries: a socket can deliver half a
line, or three lines and the start of a fourth. ``ReactiveConcurrency/Publisher/parse(with:maxBuffered:)-(Parser<Input,E,A>,_)``
frames them incrementally. Each value is emitted as soon as it has arrived in full, and the rest
waits in a buffer for the next chunk.

```swift
import DataStructure
import ReactiveConcurrency
import ReactiveConcurrencyParsing

typealias P<A: Sendable> = StringParser<A, ParseError<Substring.Index>>
let line = P<Substring>.prefix(while: { $0 != "\n" })
    .map(String.init)
    .seqLeft(P<Void>.literal("\n"))

socket.text                 // Publisher<String, IOError>: "he", "llo\nwor", "ld\n"
    .parse(with: line)      // Publisher<String, StreamParseFailure<IOError, ParseError<…>>>: "hello", "world"
```

### Self-delimiting parsers

The parser must decide where a value ends from the data: a terminator (like the newline above), or
a length or count prefix. A parser that reads "until the input ends" can cut a value at a chunk
boundary.

### When a failure is final

A parser failing on a partial buffer can mean "not enough input yet" or "this will never parse", and
nothing in the failure tells the two apart. So a failure waits for more input. It fails the stream
when the buffer outgrows `maxBuffered` (65 536 elements by default) or the stream ends with input
left that doesn't parse. A parser that succeeds without consuming anything fails with
``StreamParseFailure/noProgress`` rather than producing the same value forever.

Failures stay typed: ``StreamParseFailure`` keeps the upstream's failure, the parser's error and
`noProgress` apart, and ``StreamPrintFailure`` does the same for printing.

### Printing

``ReactiveConcurrency/Publisher/print(with:)-(Printer<Chunk,E,Output,V>)`` writes one chunk per value
and fails on the first value the printer refuses. With a `Codec`, printing and then parsing the
chunks gives the values back.

```swift
let digit = Codec<Substring, ParseError<Substring.Index>, Character>.digit
digits.print(with: digit)                       // Publisher<Substring, StreamPrintFailure<Never, ParseError<…>>>
```

### DeferredStream and Framer

`DeferredStream` has the same operators. It has no failure channel, so the failure that ends the
stream arrives as a last `.failure` element. The framing itself is a pure value, ``Framer``: feed it
chunks and read the values off each step, with no stream involved, which is how its rules are tested.

## Topics

### Parsing and printing streams

- ``ReactiveConcurrency/Publisher/parse(with:maxBuffered:)-(Parser<Input,E,A>,_)``
- ``ReactiveConcurrency/Publisher/parse(with:maxBuffered:)-(Codec<Input,E,A>,_)``
- ``ReactiveConcurrency/Publisher/print(with:)-(Printer<Chunk,E,Output,V>)``
- ``ReactiveConcurrency/Publisher/print(with:)-(Codec<Chunk,E,Output>)``

### Failures

- ``StreamParseFailure``
- ``StreamPrintFailure``

### Framing

- ``Framer``
