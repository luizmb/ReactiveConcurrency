// SPDX-License-Identifier: Apache-2.0

/// Why a parsed stream failed: the upstream failed, the input couldn't be parsed, or the parser
/// would repeat forever. Each cause keeps its own type; nothing is erased.
public enum StreamParseFailure<Upstream: Error, Parse: Error>: Error {
    /// The upstream publisher failed.
    case upstream(Upstream)
    /// The buffered input doesn't parse: it outgrew `maxBuffered` without yielding a value, or the
    /// stream ended with input left that doesn't parse.
    case parse(Parse)
    /// The parser succeeded without consuming input, so it would produce the same value forever.
    case noProgress
}

extension StreamParseFailure: Equatable where Upstream: Equatable, Parse: Equatable {}

/// Why a printed stream failed: the upstream failed, or a value couldn't be printed.
public enum StreamPrintFailure<Upstream: Error, Print: Error>: Error {
    /// The upstream publisher failed.
    case upstream(Upstream)
    /// The printer refused a value.
    case print(Print)
}

extension StreamPrintFailure: Equatable where Upstream: Equatable, Print: Equatable {}
