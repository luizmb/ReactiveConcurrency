#!/usr/bin/env swift
// SPDX-License-Identifier: Apache-2.0
//
// Generates the newtype monad-transformer stacks over ReactiveConcurrency's effect types
// (`DeferredTaskTResult`, `ReaderTPublisher`, …), following FP's model: one struct per stack,
// wrapping the whole nested value, with its own `map` / `<£>` / `<*>` / `>>-`.
//
// Which capabilities a stack gets (running, lifting, mtl, Alternative, Bifunctor, Zip, …) comes from
// per-layer facts and one composition rule per capability, the same table FP's generator uses for
// its own stacks (FP#127; this side is ReactiveConcurrency#43). `docs/transformer-coverage.md` is
// generated from it.
//
// Run from the package root:
//
//     swift Scripts/GenerateTransformers.swift           # writes the output
//     swift Scripts/GenerateTransformers.swift --check   # fails if the output is stale or a rule is unmet
//
// The output is checked in. Every file under `Sources/ReactiveConcurrencyTransformers/Generated/`
// and `Sources/ReactiveConcurrencyOperators/Generated/` is owned by this script: the directories are
// wiped and rewritten on each run, so never edit them by hand.
//
// Adding a stack: add one `Stack(...)` line to `inventory` below and re-run. The struct members
// delegate to the stack's internal nested-type functions (`mapTDeferredTaskResult`,
// `applyReaderPublisher`, …); `Impl` picks their names, which follow one of two families.

import Foundation

// MARK: - Model

/// One layer of a stack. The same layer behaves differently as the outer and as the inner layer.
enum Layer: String {
    case array = "Array"
    case optional = "Optional"
    case result = "Result"
    case either = "Either"
    case writer = "Writer"
    case validation = "Validation"
    case reader = "Reader"
    case stateful = "Stateful"
    case deferredTask = "DeferredTask"
    case deferredStream = "DeferredStream"
    case publisher = "Publisher"

    var name: String { rawValue }

    /// Lifting property on the outer type (`task.deferredTaskT`).
    var liftName: String { name.prefix(1).lowercased() + name.dropFirst() + "T" }

    /// Context parameters this layer adds as the OUTER layer.
    var outerParams: [Param] {
        switch self {
        case .deferredTask,
             .deferredStream: []
        case .publisher: [Param("Failure", "Error")]
        case .reader: [Param("Env")]
        case .stateful: [Param("S")]
        case .writer: [Param("W", "Monoid")]
        default: [] // never an outer layer
        }
    }

    /// Context parameters this layer adds as the INNER layer.
    var innerParams: [Param] {
        switch self {
        case .array,
             .optional,
             .deferredTask,
             .deferredStream: []
        case .result,
             .publisher: [Param("E", "Error")]
        case .either: [Param("L", "Sendable")]
        case .writer: [Param("W", "Monoid")]
        case .validation: [Param("E", "Semigroup")]
        case .stateful: [Param("S")]
        default: [] // never an inner layer
        }
    }

    /// The layer's type around `inner`, using the given context parameter names.
    func type(around inner: String, _ ctx: [String]) -> String {
        switch self {
        case .array: "[\(inner)]"
        case .optional: "\(inner)?"
        case .result: "Result<\(inner), \(ctx[0])>"
        case .either: "Either<\(ctx[0]), \(inner)>"
        case .writer: "Writer<\(ctx[0]), \(inner)>"
        case .validation: "Validation<\(ctx[0]), \(inner)>"
        case .reader: "Reader<\(ctx[0]), \(inner)>"
        case .stateful: "Stateful<\(ctx[0]), \(inner)>"
        case .deferredTask: "DeferredTask<\(inner)>"
        case .deferredStream: "DeferredStream<\(inner)>"
        case .publisher: "Publisher<\(inner), \(ctx[0])>"
        }
    }

    /// How the outer type is extended with the lifting property.
    var lift: Lift {
        switch self {
        case .deferredTask: Lift(ext: "DeferredTask", elem: "Success", ctx: [], convert: { "map { Success.\($0)($0) }" })
        case .deferredStream: Lift(ext: "DeferredStream", elem: "Element", ctx: [], convert: { "map { Element.\($0)($0) }" })
        case .publisher: Lift(ext: "Publisher", elem: "Output", ctx: ["Failure"], convert: { "map { Output.\($0)($0) }" })
        case .reader: Lift(ext: "Reader", elem: "Output", ctx: ["Environment"], convert: { "mapReader { Output.\($0)($0) }" })
        case .stateful: Lift(ext: "Stateful", elem: "A", ctx: ["S"], convert: { "mapStateful { A.\($0)($0) }" })
        case .writer: Lift(ext: "Writer", elem: "A", ctx: ["W"], convert: { "mapWriter { A.\($0)($0) }" })
        // Never an outer layer.
        default: Lift(ext: name, elem: "A", ctx: [], convert: { $0 })
        }
    }

    /// The inner-shape protocol constraining the lifting extension, and its identity conversion.
    var shape: Shape {
        switch self {
        case .array: Shape(proto: "ArrayLike", convert: "asArray", ctx: [], value: "Element")
        case .optional: Shape(proto: "OptionalLike", convert: "asOptional", ctx: [], value: "Wrapped")
        case .result: Shape(proto: "ResultLike", convert: "asResult", ctx: ["Failure"], value: "Success")
        case .either: Shape(proto: "EitherLike", convert: "asEither", ctx: ["Left"], value: "Right")
        case .writer: Shape(proto: "WriterLike", convert: "asWriter", ctx: ["Log"], value: "Value")
        case .validation: Shape(proto: "ValidationLike", convert: "asValidation", ctx: ["Errors"], value: "Value")
        case .deferredTask: Shape(proto: "DeferredTaskLike", convert: "asDeferredTask", ctx: [], value: "Success")
        case .deferredStream: Shape(proto: "DeferredStreamLike", convert: "asDeferredStream", ctx: [], value: "Element")
        case .publisher: Shape(proto: "PublisherLike", convert: "asPublisher", ctx: ["Failure"], value: "Output")
        case .stateful: Shape(proto: "StatefulLike", convert: "asStateful", ctx: ["State"], value: "Value")
        // Never an inner layer.
        default: Shape(proto: name, convert: "", ctx: [], value: "A")
        }
    }
}

// MARK: - Capability table

/// What a layer brings to a stack. Same facts as FP's generator for the layers both libraries have;
/// `DeferredTask` and `DeferredStream` are ReactiveConcurrency's own.
struct LayerFacts {
    var traversable = false
    var alternative = false
    var bifunctor = false
    var zip = false
    /// Carries a failure (`throwError` / `catchError` / `mapError`).
    var error = false
    var env = false
    var state = false
    var log = false
}

extension Layer {
    var facts: LayerFacts {
        switch self {
        case .array: LayerFacts(traversable: true, alternative: true, zip: true)
        case .optional: LayerFacts(traversable: true, alternative: true, zip: true, error: true)
        case .result: LayerFacts(traversable: true, alternative: true, bifunctor: true, zip: true, error: true)
        case .either: LayerFacts(traversable: true, alternative: true, bifunctor: true, zip: true, error: true)
        case .validation: LayerFacts(traversable: true, alternative: true, bifunctor: true, zip: true, error: true)
        case .writer: LayerFacts(traversable: true, zip: true, log: true)
        case .reader: LayerFacts(zip: true, env: true)
        case .stateful: LayerFacts(zip: true, state: true)
        case .deferredTask: LayerFacts(zip: true)
        // Concat Alternative (`<|>`, `empty`), lawful with the concat bind (#41).
        case .deferredStream: LayerFacts(alternative: true, zip: true)
        case .publisher: LayerFacts(alternative: true, bifunctor: true, zip: true, error: true)
        }
    }

    var isStream: Bool { self == .publisher || self == .deferredStream }
}

enum Capability: String, CaseIterable {
    case running = "Running"
    case monadTrans = "MonadTrans"
    case mfunctor = "MFunctor"
    case monadReader = "MonadReader"
    case monadState = "MonadState"
    case monadWriter = "MonadWriter"
    case monadError = "MonadError"
    case bifunctor = "Bifunctor"
    case alternative = "Alternative"
    case traversable = "Traversable"
    case zip = "Zip"

    /// The members the capability adds, under FP's naming standard.
    var members: String {
        switch self {
        case .running: "closure `init`, `run` (`eval`, `exec` for state)"
        case .monadTrans: "`liftOuter`, `liftInner`"
        case .mfunctor: "`hoistInner`"
        case .monadReader: "`ask`, `asks`, `local`, `contramap`"
        case .monadState: "`get`, `gets`, `put`, `modify`, `state`"
        case .monadWriter: "`tell`, `listen`, `censor`"
        case .monadError: "`throwError`, `catchError`, `mapError` (`mapLeft` for `Either`)"
        case .bifunctor: "`bimap`"
        case .alternative: "`<|>` / `alt`, `empty`"
        case .traversable: "`traverse`, `sequence`, `foldMap`"
        case .zip: "`zip`, `zipWith`"
        }
    }

    /// The composition rule, as it reads in the report.
    var rule: String {
        switch self {
        case .running: "outer is Reader, Stateful or Writer"
        case .monadTrans: "every stack"
        case .mfunctor: "every stack"
        case .monadReader: "outer is Reader"
        case .monadState: "outer is Stateful"
        case .monadWriter: "Writer in either position, and the stack is a monad"
        case .monadError: "inner carries an error, and the stack is a monad"
        case .bifunctor: "inner is a bifunctor"
        case .alternative: "inner is Alternative and the stack is a monad (or outer is Reader / Stateful); or outer is Alternative (Compose)"
        case .traversable: "both layers are traversable"
        case .zip: "the stack is applicative"
        }
    }
}

/// How a stack's `<|>` works: through the inner layer (MaybeT / ExceptT style), or through the outer one.
enum AltRoute {
    case inner
    case outer
}

struct Param {
    let name: String
    let constraint: String?

    init(_ name: String, _ constraint: String? = nil) {
        self.name = name
        self.constraint = constraint
    }

    /// `Error`, `Monoid`, `Semigroup` and `Sendable` all imply `Sendable`.
    var impliesSendable: Bool { constraint != nil }

    var declaration: String { constraint.map { "\(name): \($0)" } ?? name }

    var sendableDeclaration: String { "\(name): \(constraint ?? "Sendable")" }
}

struct Lift {
    let ext: String
    let elem: String
    let ctx: [String]
    let convert: (String) -> String
}

struct Shape {
    let proto: String
    let convert: String
    let ctx: [String]
    let value: String
}

enum Kind {
    /// Functor + applicative, no lawful monad: `TransformerStack`.
    case applicative
    /// Functor + applicative + monad: `MonadT`.
    case monad
}

struct Stack {
    let outer: Layer
    let inner: Layer
    let kind: Kind

    init(_ outer: Layer, _ inner: Layer, _ kind: Kind) {
        self.outer = outer
        self.inner = inner
        self.kind = kind
    }

    var name: String { "\(outer.name)T\(inner.name)" }

    /// Whether `capability`'s rule says it composes for this stack. The same rules as FP's generator.
    func composes(_ capability: Capability) -> Bool {
        let (o, i) = (outer.facts, inner.facts)
        switch capability {
        case .running: return [.reader, .stateful, .writer].contains(outer)
        case .monadTrans,
             .mfunctor: return true
        case .monadReader: return outer == .reader
        case .monadState: return outer == .stateful
        case .monadWriter: return (outer == .writer || inner == .writer) && kind == .monad
        case .monadError: return i.error && kind == .monad
        case .bifunctor: return i.bifunctor
        case .alternative: return altRoute != nil
        case .traversable: return o.traversable && i.traversable
        case .zip: return true
        }
    }

    /// Where `<|>` goes, if anywhere: through the inner layer on monad stacks and Reader / Stateful
    /// outers, otherwise through an Alternative outer layer.
    var altRoute: AltRoute? {
        let throughInner = inner.facts.alternative && (kind == .monad || outer == .reader || outer == .stateful)
        if throughInner { return .inner }
        let throughOuter = outer.facts.alternative && !(outer == .reader || outer == .stateful)
        return throughOuter ? .outer : nil
    }

    /// The outer layer's context parameter names.
    var outerContext: [String] { Array(contextNames.prefix(outer.outerParams.count)) }

    /// The outer layer around `value` (`Publisher<value, Failure>`, `Reader<Env, value>`, …).
    func outerOf(_ value: String) -> String { outer.type(around: value, outerContext) }

    /// The inner layer's error parameter, if it has one (`E`, `Err`, `L`).
    var innerErrorParam: Param? {
        [.result, .either, .validation, .publisher].contains(inner) ? innerParams.first : nil
    }

    var qualifiedName: String { "ReactiveConcurrencyTransformers.\(name)" }
    var infix: String { "\(outer.name)\(inner.name)" }
    var layersDoc: String { "outer `\(outer.name)`, inner `\(inner.name)`" }

    /// Inner context parameters, renamed when they collide with an outer one.
    var innerParams: [Param] {
        let outerNames = Set(outer.outerParams.map(\.name))
        return inner.innerParams.map { param in
            guard outerNames.contains(param.name) else { return param }
            return Param(["E": "Err"][param.name] ?? "Inner\(param.name)", param.constraint)
        }
    }

    /// Every ReactiveConcurrency effect type requires a `Sendable` value.
    var params: [Param] { outer.outerParams + innerParams + [Param("A", "Sendable")] }

    var contextNames: [String] { params.dropLast().map(\.name) }

    func innerType(_ value: String, _ ctx: [String]) -> String {
        inner.type(around: value, Array(ctx.suffix(innerParams.count)))
    }

    func outerType(_ value: String, _ ctx: [String]) -> String {
        outer.type(around: innerType(value, ctx), Array(ctx.prefix(outer.outerParams.count)))
    }

    func iType(_ value: String = "A") -> String { innerType(value, contextNames) }

    /// The struct type applied to the given value type, e.g. `ReaderTPublisher<Env, E, B>`.
    func applied(_ value: String, qualified: Bool = false) -> String {
        "\(qualified ? qualifiedName : name)<\((contextNames + [value]).joined(separator: ", "))>"
    }

    /// Haskell escape-hatch name, same rule as FP: by the outer layer for Reader / Stateful / streams,
    /// else by the inner layer for Optional / Either / Result / Writer, else by the outer layer.
    var escapeHatch: String {
        switch outer {
        case .reader: return "mapReaderT"
        case .stateful: return "mapStateT"
        case .publisher: return "mapPublisherT"
        case .deferredStream: return "mapDeferredStreamT"
        case .writer: return "mapWriterT"
        default: break
        }
        switch inner {
        case .optional: return "mapMaybeT"
        case .either,
             .result: return "mapExceptT"
        case .writer: return "mapWriterT"
        default: return "map\(outer.name)T"
        }
    }

    /// The where-clause shared by every algebraic member: all parameters Sendable.
    var memberWhere: String {
        let missing = params.filter { !$0.impliesSendable }.map { "\($0.name): Sendable" }
        return missing.isEmpty ? "" : " where \(missing.joined(separator: ", "))"
    }

    /// The internal nested-type functions the members delegate to. Stacks over a plain container
    /// (Array, Either, Optional, Result, Validation) use the `…T<Outer><Inner>` free functions; the
    /// Writer / Reader / Stateful stacks use `mapT` / `flatMapT` methods and unsuffixed free functions.
    var impl: Impl {
        if [.array, .either, .optional, .result, .validation, .stateful].contains(inner) || outer == .writer {
            return Impl(
                map: "mapT\(infix)(fn, rawValue)",
                apply: "applyT\(infix)(ff.rawValue, fa.rawValue)",
                liftA2: "liftA2T\(infix)(fn)(lhs.rawValue, rhs.rawValue)",
                seqRight: nil,
                seqLeft: nil,
                flatMap: "flatMapT\(infix)(rawValue) { fn($0).rawValue }"
            )
        }
        return Impl(
            map: "rawValue.mapT(fn)",
            apply: "apply\(infix)(ff.rawValue, fa.rawValue)",
            liftA2: "liftA2\(infix)(fn)(lhs.rawValue, rhs.rawValue)",
            seqRight: "seqRight\(infix)(rawValue, rhs.rawValue)",
            seqLeft: "seqLeft\(infix)(rawValue, rhs.rawValue)",
            flatMap: "rawValue.flatMapT { fn($0).rawValue }"
        )
    }
}

struct Impl {
    let map: String
    let apply: String
    let liftA2: String
    /// `nil`: derived from `liftA2`.
    let seqRight: String?
    let seqLeft: String?
    let flatMap: String
}

// MARK: - Inventory

/// Every transformer stack of the library. Kinds follow FP (Haskell as the source of truth): a
/// list inside a non-commutative effect (`ListT` done wrong), a state threaded outside the effect,
/// a state or a log that only an effect's result could decide (`WriterT` over an async effect, a
/// stream of `Stateful`) have no lawful monad, so those stacks are applicative-only.
let inventory: [Stack] = [
    // DeferredTask
    Stack(.deferredTask, .array, .applicative),
    Stack(.deferredTask, .either, .monad),
    Stack(.deferredTask, .optional, .monad),
    Stack(.deferredTask, .result, .monad),
    Stack(.deferredTask, .validation, .applicative),
    Stack(.deferredTask, .writer, .monad),
    Stack(.deferredTask, .stateful, .applicative),
    // DeferredStream
    Stack(.deferredStream, .array, .applicative),
    Stack(.deferredStream, .either, .monad),
    Stack(.deferredStream, .optional, .monad),
    Stack(.deferredStream, .result, .monad),
    Stack(.deferredStream, .validation, .applicative),
    Stack(.deferredStream, .writer, .monad),
    Stack(.deferredStream, .stateful, .applicative),
    // Publisher
    Stack(.publisher, .array, .applicative),
    Stack(.publisher, .either, .monad),
    Stack(.publisher, .optional, .monad),
    Stack(.publisher, .result, .monad),
    Stack(.publisher, .validation, .applicative),
    Stack(.publisher, .writer, .monad),
    Stack(.publisher, .stateful, .applicative),
    // Reader
    Stack(.reader, .deferredTask, .monad),
    Stack(.reader, .deferredStream, .monad),
    Stack(.reader, .publisher, .monad),
    // Stateful
    Stack(.stateful, .deferredTask, .applicative),
    Stack(.stateful, .deferredStream, .applicative),
    Stack(.stateful, .publisher, .applicative),
    // Writer
    Stack(.writer, .deferredTask, .applicative),
    Stack(.writer, .deferredStream, .applicative),
    Stack(.writer, .publisher, .applicative)
]

// MARK: - Emission helpers

let header = """
// SPDX-License-Identifier: Apache-2.0
// Generated by Scripts/GenerateTransformers.swift; do not edit.
// Regenerate with `swift Scripts/GenerateTransformers.swift` from the package root.
"""

func file(imports: [String], body: String) -> String {
    header + "\n\n" + imports.map { "import \($0)" }.joined(separator: "\n") + "\n\n" + body + "\n"
}

/// Renames whole-word identifiers (`A` → `B`, `Env` → `Env2`) in a type expression.
func rename(_ text: String, _ map: [String: String]) -> String {
    var output = ""
    var word = ""
    func flush() {
        output += map[word] ?? word
        word = ""
    }
    for char in text {
        if char.isLetter || char.isNumber || char == "_" {
            word.append(char)
        } else {
            flush()
            output.append(char)
        }
    }
    flush()
    return output
}

// MARK: - Struct file

func structFile(_ stack: Stack) -> String {
    let name = stack.name
    let generics = stack.params.map(\.declaration).joined(separator: ", ")
    let conformance = stack.kind == .monad ? "MonadT" : "TransformerStack"
    let renames = Dictionary(uniqueKeysWithValues: stack.params.map { ($0.name, $0.name == "A" ? "B" : $0.name + "2") })
    let hatchGenerics = stack.params.map { Param(renames[$0.name] ?? $0.name, $0.constraint).declaration }
        .joined(separator: ", ")
    let hatchStruct = rename("\(name)<\(stack.params.map(\.name).joined(separator: ", "))>", renames)
    let kindDoc = switch stack.kind {
    case .monad: "A lawful monad (`MonadT`): functor, applicative and monad surface."
    case .applicative: "No lawful monad exists for this stack, so it is applicative-only (`TransformerStack`), like Haskell's `Compose`."
    }
    let outerCtx = Array(stack.contextNames.prefix(stack.outer.outerParams.count))

    let parts: [String?] = [
        """
        /// The `\(stack.outerType("A", stack.contextNames))` stack (\(stack.layersDoc)) as its own type.
        ///
        /// \(kindDoc)
        /// Wrap a nested value with `init(_:)` or the `.\(stack.outer.liftName)` lifting property, and leave with `rawValue`.
        public struct \(name)<\(generics)>: \(conformance) {
            /// The inner layer of the stack.
            public typealias I = \(stack.iType())
            /// The whole nested value.
            public typealias O = \(stack.outer.type(around: "I", outerCtx))

            /// The wrapped nested value.
            public let rawValue: O

            /// Wraps a nested value.
            /// - Parameter rawValue: The nested value.
            public init(rawValue: O) {
                self.rawValue = rawValue
            }

            /// Wraps a nested value (unlabelled, for point-free use).
            /// - Parameter rawValue: The nested value.
            public init(_ rawValue: O) {
                self.rawValue = rawValue
            }

            /// Escape hatch: transforms the whole nested value, reaching the full API of the underlying types.
            /// `\(stack.escapeHatch) (fmap f)` covers "transform the inner value".
            /// - Parameter fn: Transformation of the nested value.
            /// - Returns: The stack over the transformed nested value.
            public func \(stack.escapeHatch)<\(hatchGenerics)>(
                _ fn: (O) -> \(hatchStruct).O
            ) -> \(hatchStruct) {
                \(hatchStruct)(fn(rawValue))
            }
        }
        """,
        sendableExtension(stack),
        functorExtension(stack),
        applicativeExtension(stack),
        stack.kind == .monad ? monadExtension(stack) : nil
    ] + capabilityExtensions(stack) + [liftExtension(stack)]

    return file(imports: ["CoreFP", "DataStructure", "ReactiveConcurrency"], body: parts.compactMap(\.self).joined(separator: "\n\n"))
}

// MARK: - Capability extensions

/// Every capability member the table says the stack gets, in a fixed order.
func capabilityExtensions(_ stack: Stack) -> [String?] {
    [
        stack.composes(.running) ? runningExtension(stack) : nil,
        liftOneLayerExtension(stack),
        stack.composes(.monadReader) ? monadReaderExtension(stack) : nil,
        stack.composes(.monadState) ? monadStateExtension(stack) : nil,
        stack.composes(.monadWriter) ? monadWriterExtension(stack) : nil,
        stack.composes(.monadError) ? monadErrorExtension(stack) : nil,
        stack.composes(.alternative) ? alternativeExtension(stack) : nil,
        stack.composes(.bifunctor) ? bifunctorExtension(stack) : nil,
        zipExtension(stack),
        hoistExtension(stack),
        errorSideExtension(stack)
    ]
}

/// A doc comment wrapped to 100 columns, continuation lines indented by `indent` spaces.
func docComment(_ text: String, indent: Int = 4) -> String {
    var lines: [String] = []
    var line = "///"
    for word in text.split(separator: " ") {
        if line.count + 1 + word.count > 100 - indent, line != "///" {
            lines.append(line)
            line = "///"
        }
        line += " " + word
    }
    lines.append(line)
    return lines.joined(separator: "\n" + String(repeating: " ", count: indent))
}

/// Lines joined with a newline and `indent` spaces, so a multi-line body lands at its scope's indentation.
func block(_ lines: [String], indent: Int = 8) -> String {
    let pad = String(repeating: " ", count: indent)
    return lines.enumerated().map { index, line in index == 0 || line.isEmpty ? line : pad + line }.joined(separator: "\n")
}

/// `where` clause for an extension whose members also fix `A`, e.g. `A == Void`.
func whereFixing(_ stack: Stack, _ fixed: String) -> String {
    let others = stack.params.dropLast().filter { !$0.impliesSendable }.map { "\($0.name): Sendable" }
    return " where " + (others + [fixed]).joined(separator: ", ")
}

func runningExtension(_ stack: Stack) -> String {
    let selfA = stack.applied("A")
    switch stack.outer {
    case .reader:
        let global = rename(selfA, ["Env": "GlobalEnv"])
        return """
        // MARK: - Running

        public extension \(stack.name)\(stack.memberWhere) {
            /// Wraps a function of the environment.
            /// - Parameter fn: Computes the inner layer from the environment.
            init(_ fn: @escaping @Sendable (Env) -> I) {
                self.init(Reader(fn))
            }

            /// Runs the stack against an environment.
            /// runReaderT :: ReaderT r m a -> r -> m a
            /// - Parameter env: The environment.
            /// - Returns: The inner layer.
            func run(_ env: Env) -> I {
                rawValue.run(env)
            }

            /// Runs the stack against an environment, same as ``run(_:)``.
            /// - Parameter env: The environment.
            /// - Returns: The inner layer.
            func callAsFunction(_ env: Env) -> I {
                run(env)
            }

            /// Adapts the stack to a larger environment by extracting this one from it first.
            /// withReaderT :: (r' -> r) -> ReaderT r m a -> ReaderT r' m a
            /// - Parameter fn: Extracts `Env` from a `GlobalEnv`.
            /// - Returns: The stack running against `GlobalEnv`.
            func contramap<GlobalEnv: Sendable>(
                _ fn: @escaping @Sendable (GlobalEnv) -> Env
            ) -> \(global) {
                \(global)(rawValue.contramap(fn))
            }

            /// Curried, point-free form of ``contramap(_:)``.
            /// withReaderT :: (r' -> r) -> ReaderT r m a -> ReaderT r' m a
            /// - Parameter fn: Extracts `Env` from a `GlobalEnv`.
            /// - Returns: A function adapting a stack to `GlobalEnv`.
            static func contramap<GlobalEnv: Sendable>(
                _ fn: @escaping @Sendable (GlobalEnv) -> Env
            ) -> @Sendable (\(selfA)) -> \(global) {
                { $0.contramap(fn) }
            }
        }
        """
    case .stateful:
        return """
        // MARK: - Running

        public extension \(stack.name)\(stack.memberWhere) {
            /// Wraps a state transition that produces the inner layer.
            /// - Parameter fn: Computes the inner layer, updating the state in place.
            init(_ fn: @escaping @Sendable (inout S) -> I) {
                self.init(Stateful(fn))
            }

            /// Runs the stack from an initial state.
            /// runStateT :: StateT s m a -> s -> m (a, s)
            /// - Parameter initial: The initial state.
            /// - Returns: The inner layer and the final state.
            func run(_ initial: S) -> (value: I, state: S) {
                rawValue.run(initial)
            }

            /// Runs the stack from an initial state, keeping the inner layer.
            /// evalStateT :: StateT s m a -> s -> m a
            /// - Parameter initial: The initial state.
            /// - Returns: The inner layer.
            func eval(_ initial: S) -> I {
                run(initial).value
            }

            /// Runs the stack from an initial state, keeping the final state.
            /// execStateT :: StateT s m a -> s -> m s
            /// - Parameter initial: The initial state.
            /// - Returns: The final state.
            func exec(_ initial: S) -> S {
                run(initial).state
            }
        }
        """
    default: // .writer
        return """
        // MARK: - Running

        public extension \(stack.name)\(stack.memberWhere) {
            /// Wraps an inner layer and the log written alongside it.
            /// - Parameters:
            ///   - value: The inner layer.
            ///   - log: The log.
            init(_ value: I, log: W) {
                self.init(Writer(value, log))
            }

            /// Runs the stack.
            /// runWriterT :: WriterT w m a -> m (a, w)
            /// - Returns: The inner layer and the log.
            func run() -> (value: I, log: W) {
                rawValue.run()
            }
        }
        """
    }
}

func liftOneLayerExtension(_ stack: Stack) -> String {
    let selfA = stack.applied("A")
    return """
    // MARK: - Lifting one layer

    public extension \(stack.name)\(stack.memberWhere) {
        /// Lifts the outer layer around a plain value, filling the inner layer with `pure`.
        /// lift :: m a -> t m a  (when the outer layer is the base monad)
        /// - Parameter outer: The outer layer around a value.
        /// - Returns: The stack.
        static func liftOuter(_ outer: \(stack.outerOf("A"))) -> \(selfA) {
            \(selfA)(outer.map { I.pure($0) })
        }

        /// Lifts the inner layer, filling the outer layer with `pure`.
        /// lift :: m a -> t m a  (when the inner layer is the base monad)
        /// - Parameter inner: The inner layer.
        /// - Returns: The stack.
        static func liftInner(_ inner: I) -> \(selfA) {
            \(selfA)(.pure(inner))
        }
    }
    """
}

func monadReaderExtension(_ stack: Stack) -> String {
    let selfA = stack.applied("A")
    return """
    // MARK: - MonadReader

    public extension \(stack.name)\(stack.memberWhere) {
        /// Reads a value from the environment.
        /// asks :: (r -> a) -> m a
        /// - Parameter fn: Projects the value from the environment.
        /// - Returns: The stack holding the projected value.
        static func asks(_ fn: @escaping @Sendable (Env) -> A) -> \(selfA) {
            \(selfA) { I.pure(fn($0)) }
        }

        /// Runs the stack against a modified environment.
        /// local :: (r -> r) -> m a -> m a
        /// - Parameter fn: Transforms the environment before this stack sees it.
        /// - Returns: The stack running against the transformed environment.
        func local(_ fn: @escaping @Sendable (Env) -> Env) -> \(selfA) {
            \(selfA)(rawValue.local(fn))
        }
    }

    public extension \(stack.name)\(whereFixing(stack, "A == Env")) {
        /// The environment itself.
        /// ask :: m r
        static var ask: \(selfA) {
            asks { $0 }
        }
    }
    """
}

func monadStateExtension(_ stack: Stack) -> String {
    let selfA = stack.applied("A")
    return """
    // MARK: - MonadState

    public extension \(stack.name)\(stack.memberWhere) {
        /// Reads a value from the state.
        /// gets :: (s -> a) -> m a
        /// - Parameter fn: Projects the value from the state.
        /// - Returns: The stack holding the projected value, leaving the state alone.
        static func gets(_ fn: @escaping @Sendable (S) -> A) -> \(selfA) {
            \(selfA) { state in I.pure(fn(state)) }
        }

        /// Reads the state and replaces it in one step.
        /// state :: (s -> (a, s)) -> m a
        /// - Parameter fn: Computes the value and the next state from the current state.
        /// - Returns: The stack holding the value, with the state replaced.
        static func state(_ fn: @escaping @Sendable (S) -> (A, S)) -> \(selfA) {
            \(selfA) { state in
                let (value, next) = fn(state)
                state = next
                return I.pure(value)
            }
        }
    }

    public extension \(stack.name)\(whereFixing(stack, "A == S")) {
        /// The state itself.
        /// get :: m s
        static var get: \(selfA) {
            gets { $0 }
        }
    }

    public extension \(stack.name)\(whereFixing(stack, "A == Void")) {
        /// Replaces the state.
        /// put :: s -> m ()
        /// - Parameter new: The new state.
        /// - Returns: The stack that replaces the state.
        static func put(_ new: S) -> \(selfA) {
            \(selfA) { state in
                state = new
                return I.pure(())
            }
        }

        /// Transforms the state.
        /// modify :: (s -> s) -> m ()
        /// - Parameter fn: Computes the next state from the current one.
        /// - Returns: The stack that transforms the state.
        static func modify(_ fn: @escaping @Sendable (S) -> S) -> \(selfA) {
            \(selfA) { state in
                state = fn(state)
                return I.pure(())
            }
        }
    }
    """
}

func monadWriterExtension(_ stack: Stack) -> String {
    let selfA = stack.applied("A")
    let listened = stack.applied("(A, W)")
    return """
    // MARK: - MonadWriter

    public extension \(stack.name)\(stack.memberWhere) {
        /// Pairs each value with the log written alongside it.
        /// listen :: m a -> m (a, w)
        /// - Returns: The stack holding the values and their logs.
        func listen() -> \(listened) {
            \(listened)(rawValue.map { $0.listen() })
        }

        /// Transforms the log written alongside each value.
        /// censor :: (w -> w) -> m a -> m a
        /// - Parameter fn: Transforms the log.
        /// - Returns: The stack with the transformed logs.
        func censor(_ fn: @escaping @Sendable (W) -> W) -> \(selfA) {
            \(selfA)(rawValue.map { $0.censor(fn) })
        }
    }

    public extension \(stack.name)\(whereFixing(stack, "A == Void")) {
        /// Writes to the log.
        /// tell :: w -> m ()
        /// - Parameter log: The entry to append.
        /// - Returns: The stack that writes `log`.
        static func tell(_ log: W) -> \(selfA) {
            \(selfA)(.pure(Writer((), log)))
        }
    }
    """
}

func monadErrorExtension(_ stack: Stack) -> String {
    let selfA = stack.applied("A")
    switch stack.inner {
    case .optional:
        return """
        // MARK: - MonadError

        public extension \(stack.name)\(stack.memberWhere) {
            /// The failed stack (`nil` inside).
            /// throwError :: () -> m a
            /// - Returns: The stack holding `nil`.
            static func throwError() -> \(selfA) {
                \(selfA)(O.pure(nil))
            }

            /// Recovers from `nil` with another stack; values pass through.
            /// catchError :: m a -> (() -> m a) -> m a
            /// - Parameter handler: The stack to run instead of `nil`.
            /// - Returns: The recovered stack.
            func catchError(_ handler: @escaping @Sendable () -> \(selfA)) -> \(selfA) {
                \(selfA)(rawValue.flatMap { inner in
                    switch inner {
                    case .none:
                        handler().rawValue

                    case .some:
                        O.pure(inner)
                    }
                })
            }
        }
        """
    case .publisher:
        let error = stack.innerParams[0].name
        return """
        // MARK: - MonadError

        public extension \(stack.name)\(stack.memberWhere) {
            /// The stack failed with `error`, whatever the environment.
            /// throwError :: e -> m a
            /// - Parameter error: The failure.
            /// - Returns: The failed stack.
            static func throwError(_ error: \(error)) -> \(selfA) {
                \(selfA) { _ in .fail(error) }
            }

            /// Recovers from a failure with another stack, run against the same environment;
            /// values pass through.
            /// catchError :: m a -> (e -> m a) -> m a
            /// - Parameter handler: Builds the stack to run from the failure.
            /// - Returns: The recovered stack.
            func catchError(_ handler: @escaping @Sendable (\(error)) -> \(selfA)) -> \(selfA) {
                \(selfA) { env in run(env).catch { handler($0).run(env) } }
            }
        }
        """
    default: // .result, .either
        let error = stack.innerParams[0].name
        let (failed, succeeded) = stack.inner == .result ? (".failure", ".success") : (".left", ".right")
        return """
        // MARK: - MonadError

        public extension \(stack.name)\(stack.memberWhere) {
            /// The stack failed with `error`.
            /// throwError :: e -> m a
            /// - Parameter error: The failure.
            /// - Returns: The failed stack.
            static func throwError(_ error: \(error)) -> \(selfA) {
                \(selfA)(O.pure(\(failed)(error)))
            }

            /// Recovers from a failure with another stack; values pass through.
            /// catchError :: m a -> (e -> m a) -> m a
            /// - Parameter handler: Builds the stack to run from the failure.
            /// - Returns: The recovered stack.
            func catchError(_ handler: @escaping @Sendable (\(error)) -> \(selfA)) -> \(selfA) {
                \(selfA)(rawValue.flatMap { inner in
                    switch inner {
                    case let \(failed)(error):
                        handler(error).rawValue

                    case \(succeeded):
                        O.pure(inner)
                    }
                })
            }
        }
        """
    }
}

func alternativeExtension(_ stack: Stack) -> String? {
    guard let route = stack.altRoute else { return nil }
    let selfA = stack.applied("A")
    let doc: String
    let body: String
    var empty: String?
    switch route {
    case .outer:
        doc = "Choice through the outer layer: all of `lhs`, then all of `rhs` (`\(stack.outer.name).alt`, concat)."
        body = "\(selfA)(O.alt(lhs.rawValue, rhs().rawValue))"
        empty = "O.empty()"
    case .inner:
        let succeeded: String? = switch stack.inner {
        case .optional: ".some"
        case .result: ".success"
        case .either: ".right"
        default: nil
        }
        if let succeeded {
            doc = "Choice. Runs `lhs`; where its \(stack.inner.name) value failed, runs `rhs` and combines with `\(stack.inner.name).alt`."
            body = block([
                "\(selfA)(lhs.rawValue.flatMap { left in",
                "    switch left {",
                "    case \(succeeded):",
                "        O.pure(left)",
                "",
                "    default:",
                "        rhs().rawValue.map { right in I.alt(left, right) }",
                "    }",
                "})"
            ])
        } else {
            doc = "Choice through the inner layer: runs both and combines them with `\(stack.inner.name).alt`."
            body = block([
                "\(selfA)(lhs.rawValue.flatMap { left in",
                "    rhs().rawValue.map { right in I.alt(left, right) }",
                "})"
            ])
        }
        empty = switch stack.inner {
        case .optional: "O.pure(nil)"
        case .array: "O.pure([])"
        case .publisher,
             .deferredStream: "O.pure(I.empty())"
        default: nil
        }
    }
    let emptyMember = empty.map { expression in
        """


            /// The identity of ``alt(_:_:)``: no value.
            /// empty :: f a
            static var empty: \(selfA) {
                \(selfA)(\(expression))
            }
        """
    } ?? ""
    return """
    // MARK: - Alternative

    public extension \(stack.name)\(stack.memberWhere) {
        \(docComment(doc))
        /// (<|>) :: f a -> f a -> f a
        /// - Parameters:
        ///   - lhs: The first choice.
        ///   - rhs: The fallback, built only when needed.
        /// - Returns: The combined stack.
        static func alt(
            _ lhs: \(selfA),
            _ rhs: @autoclosure @escaping @Sendable () -> \(selfA)
        ) -> \(selfA) {
            \(body)
        }\(emptyMember)
    }
    """
}

func bifunctorExtension(_ stack: Stack) -> String {
    let error = stack.innerParams[0]
    let error2 = error.name + "2"
    let target = rename(stack.applied("B"), [error.name: error2])
    let constraint = error.constraint ?? "Sendable"
    let (signature, call) = switch stack.inner {
    case .either:
        (
            "func bimap<\(error2): \(constraint), B: Sendable>(\n        _ leftFn: @escaping @Sendable (\(error.name)) -> \(error2),\n        _ rightFn: @escaping @Sendable (A) -> B\n    )",
            "$0.bimap(leftFn, rightFn)"
        )
    case .validation:
        (
            "func bimap<\(error2): \(constraint), B: Sendable>(\n        _ errorFn: @escaping @Sendable (\(error.name)) -> \(error2),\n        _ valueFn: @escaping @Sendable (A) -> B\n    )",
            "$0.bimap(errorFn, valueFn)"
        )
    case .publisher:
        (
            "func bimap<B: Sendable, \(error2): \(constraint)>(\n        _ valueFn: @escaping @Sendable (A) -> B,\n        _ errorFn: @escaping @Sendable (\(error.name)) -> \(error2)\n    )",
            "$0.map(valueFn).mapError(errorFn)"
        )
    default: // .result
        (
            "func bimap<B: Sendable, \(error2): \(constraint)>(\n        _ valueFn: @escaping @Sendable (A) -> B,\n        _ errorFn: @escaping @Sendable (\(error.name)) -> \(error2)\n    )",
            "$0.bimap(valueFn, errorFn)"
        )
    }
    return """
    // MARK: - Bifunctor

    public extension \(stack.name)\(stack.memberWhere) {
        /// Maps both sides of the inner \(stack.inner.name) at once, in the same argument order as `\(stack.inner.name).bimap`.
        /// bimap :: (a -> b) -> (c -> d) -> t a c -> t b d
        \(signature) -> \(target) {
            \(target)(rawValue.map { \(call) })
        }
    }
    """
}

/// Pairs two inner values into the inner layer of a pair (the inner applicative's `zip`).
func innerZip(_ stack: Stack, _ lhs: String, _ rhs: String) -> String {
    switch stack.inner {
    case .validation,
         .writer,
         .stateful: "\(stack.iType("(A, B)")).zip(\(lhs), \(rhs))"
    default: "\(lhs).flatMap { a in \(rhs).map { b in (a, b) } }"
    }
}

func zipExtension(_ stack: Stack) -> String {
    let pair = stack.applied("(A, B)")
    let doc: String
    let body: String
    switch stack.outer {
    case .publisher:
        doc =
            "Pairs the two stacks positionally, element by element (`Publisher.zip`), pairing each two inner values; truncates to the shorter side. Unlike `<*>`, which is the cartesian product."
        body = block([
            "\(pair)(rawValue.zip(other.rawValue).map { pair in",
            "    \(innerZip(stack, "pair.0", "pair.1"))",
            "})"
        ])
    case .deferredStream:
        doc =
            "Pairs the two stacks positionally, element by element (`DeferredStream.zip`), pairing each two inner values; truncates to the shorter side. Unlike `<*>`, which is the cartesian product."
        body = block([
            "\(pair)(DeferredStream.zip(rawValue, other.rawValue).map { pair in",
            "    \(innerZip(stack, "pair.0", "pair.1"))",
            "})"
        ])
    default:
        if stack.inner.isStream {
            func zipped(_ left: String, _ right: String) -> String {
                stack.inner == .publisher ? "\(left).zip(\(right))" : "DeferredStream.zip(\(left), \(right))"
            }
            doc =
                "Pairs the inner streams positionally, element by element (`\(stack.inner.name).zip`), truncating to the shorter side; the outer layers combine as in `<*>`. Unlike `<*>`, which takes the cartesian product of the streams."
            body = switch stack.outer {
            case .reader: "\(pair) { env in \(zipped("run(env)", "other.run(env)")) }"
            case .stateful:
                block([
                    "\(pair) { state in",
                    "    let left = rawValue.runInPlace(&state)",
                    "    let right = other.rawValue.runInPlace(&state)",
                    "    return \(zipped("left", "right"))",
                    "}"
                ])
            default: // .writer
                block([
                    "\(pair)(",
                    "    \(zipped("rawValue.value", "other.rawValue.value")),",
                    "    log: W.combine(rawValue.log, other.rawValue.log)",
                    ")"
                ])
            }
        } else {
            doc = "Pairs the values of two stacks (applicative, left to right)."
            body = "\(pair).liftA2 { ($0, $1) }(self, other)"
        }
    }
    return """
    // MARK: - Zip

    public extension \(stack.name)\(stack.memberWhere) {
        \(docComment(doc))
        /// zip :: f a -> f b -> f (a, b)
        /// - Parameter other: The second stack.
        /// - Returns: The stack holding both values.
        func zip<B: Sendable>(_ other: \(stack.applied("B"))) -> \(pair) {
            \(body)
        }

        /// Combines the values of two stacks with `fn`, paired as ``zip(_:)`` pairs them.
        /// zipWith :: (a -> b -> c) -> f a -> f b -> f c
        /// - Parameters:
        ///   - other: The second stack.
        ///   - fn: Combines the two values.
        /// - Returns: The stack holding the combined values.
        func zipWith<B: Sendable, C: Sendable>(
            _ other: \(stack.applied("B")),
            _ fn: @escaping @Sendable (A, B) -> C
        ) -> \(stack.applied("C")) {
            zip(other).map { pair in fn(pair.0, pair.1) }
        }
    }
    """
}

func hoistExtension(_ stack: Stack) -> String {
    """
    // MARK: - MFunctor

    public extension \(stack.name)\(stack.memberWhere) {
        /// Changes the inner layer with `nat` and keeps the outer one. `nat` should be a natural
        /// transformation (it changes the layer, not the value inside it). Lift the result into the
        /// stack of the new layers with its lifting property (`.\(stack.outer.liftName)`).
        /// hoist :: (forall a. m a -> n a) -> t m b -> t n b
        /// - Parameter nat: Turns the inner layer into another one.
        /// - Returns: The nested value with the new inner layer.
        func hoistInner<I2: Sendable>(_ nat: @escaping @Sendable (I) -> I2) -> \(stack.outerOf("I2")) {
            rawValue.map(nat)
        }
    }
    """
}

func errorSideExtension(_ stack: Stack) -> String? {
    guard let error = stack.innerErrorParam else { return nil }
    let error2 = error.name + "2"
    let target = rename(stack.applied("A"), [error.name: error2])
    let constraint = error.constraint ?? "Sendable"
    let (name, doc, call) = stack.inner == .either
        ? ("mapLeft", "Transforms the left side of the inner layer, leaving values alone.", "mapLeft")
        : ("mapError", "Transforms the failure of the inner layer, leaving values alone.", "mapError")
    return """
    // MARK: - Error side

    public extension \(stack.name)\(stack.memberWhere) {
        /// \(doc)
        /// withExceptT :: (e -> e') -> t e a -> t e' a
        /// - Parameter fn: Transforms the failure.
        /// - Returns: The stack with the transformed failure.
        func \(name)<\(error2): \(constraint)>(_ fn: @escaping @Sendable (\(error.name)) -> \(error2)) -> \(target) {
            \(target)(rawValue.map { $0.\(call)(fn) })
        }
    }
    """
}

func sendableExtension(_ stack: Stack) -> String {
    // Reader / Stateful store a `@Sendable` closure; the effect types are Sendable for a Sendable value.
    if stack.outer == .reader || stack.outer == .stateful { return "extension \(stack.name): Sendable {}" }
    let conditions = stack.params.filter { !$0.impliesSendable }.map { "\($0.name): Sendable" }
    return conditions.isEmpty
        ? "extension \(stack.name): Sendable {}"
        : "extension \(stack.name): Sendable where \(conditions.joined(separator: ", ")) {}"
}

func functorExtension(_ stack: Stack) -> String {
    let selfA = stack.applied("A")
    let target = stack.applied("B")
    return """
    // MARK: - Functor

    public extension \(stack.name)\(stack.memberWhere) {
        /// Maps the value inside both layers.
        /// fmap :: (a -> b) -> t a -> t b
        /// - Parameter fn: Transformation of the innermost value.
        /// - Returns: The stack with the transformed value.
        func map<B: Sendable>(
            _ fn: @escaping @Sendable (A) -> B
        ) -> \(target) {
            \(target)(\(stack.impl.map))
        }

        /// Curried, point-free form of ``map(_:)``.
        /// fmap :: (a -> b) -> t a -> t b
        /// - Parameter fn: Transformation of the innermost value.
        /// - Returns: A function mapping `fn` over a stack.
        static func fmap<B: Sendable>(
            _ fn: @escaping @Sendable (A) -> B
        ) -> @Sendable (\(selfA)) -> \(target) {
            { $0.map(fn) }
        }
    }
    """
}

func applicativeExtension(_ stack: Stack) -> String {
    let selfA = stack.applied("A")
    let selfB = stack.applied("B")
    let impl = stack.impl
    // A monad stack derives its applicative from its bind (Haskell's `ap`), so `<*>` always agrees
    // with `>>-`: the left effect runs first and, on a short-circuit, the right one never runs.
    let derived = stack.kind == .monad
    let applyBody = derived ? "ff.flatMap { function in fa.map { function($0) } }" : "\(selfA)(\(impl.apply))"
    let liftA2Body = derived ? "lhs.flatMap { left in rhs.map { right in fn(left, right) } }" : "\(selfA)(\(impl.liftA2))"
    let seqRightBody = derived
        ? "flatMap { _ in rhs }"
        : impl.seqRight.map { "\(selfB)(\($0))" } ?? "\(selfB).liftA2 { (_: A, right: B) in right }(self, rhs)"
    let seqLeftBody = derived
        ? "flatMap { left in rhs.map { _ in left } }"
        : impl.seqLeft.map { "\(selfA)(\($0))" } ?? "\(selfA).liftA2 { (left: A, _: B) in left }(self, rhs)"
    return """
    // MARK: - Applicative

    public extension \(stack.name)\(stack.memberWhere) {
        /// Lifts a value into both layers.
        /// pure :: a -> t a
        /// - Parameter value: The value to lift.
        /// - Returns: The minimal stack holding `value`.
        static func pure(_ value: A) -> \(selfA) {
            \(selfA)(.pure(I.pure(value)))
        }

        /// Applies the functions inside a stack to the values inside another.
        /// (<*>) :: t (a -> b) -> t a -> t b
        /// - Parameters:
        ///   - ff: The stack of functions.
        ///   - fa: The stack of arguments.
        /// - Returns: The stack of results.
        static func apply<Input: Sendable>(
            _ ff: \(stack.applied("@Sendable (Input) -> A")),
            _ fa: \(stack.applied("Input"))
        ) -> \(selfA) {
            \(applyBody)
        }

        /// Lifts a binary function to work on two stacks.
        /// liftA2 :: (a1 -> a2 -> a) -> t a1 -> t a2 -> t a
        /// - Parameter fn: The binary function.
        /// - Returns: A function combining two stacks with `fn`.
        static func liftA2<A1: Sendable, A2: Sendable>(
            _ fn: @escaping @Sendable (A1, A2) -> A
        ) -> @Sendable (\(stack.applied("A1")), \(stack.applied("A2"))) -> \(selfA) {
            { lhs, rhs in
                \(liftA2Body)
            }
        }

        /// Sequences two stacks, keeping the right result.
        /// (*>) :: t a -> t b -> t b
        /// - Parameter rhs: The stack whose result is kept.
        /// - Returns: The combined stack.
        func seqRight<B: Sendable>(
            _ rhs: \(selfB)
        ) -> \(selfB) {
            \(seqRightBody)
        }

        /// Sequences two stacks, keeping the left result.
        /// (<*) :: t a -> t b -> t a
        /// - Parameter rhs: The stack whose result is discarded.
        /// - Returns: The combined stack.
        func seqLeft<B: Sendable>(
            _ rhs: \(selfB)
        ) -> \(selfA) {
            \(seqLeftBody)
        }
    }
    """
}

func monadExtension(_ stack: Stack) -> String {
    let selfA = stack.applied("A")
    let selfB = stack.applied("B")
    return """
    // MARK: - Monad

    public extension \(stack.name)\(stack.memberWhere) {
        /// Monadic bind over the whole stack.
        /// (>>=) :: t a -> (a -> t b) -> t b
        /// - Parameter fn: Continuation returning the next stack.
        /// - Returns: The bound stack.
        func flatMap<B: Sendable>(
            _ fn: @escaping @Sendable (A) -> \(selfB)
        ) -> \(selfB) {
            \(selfB)(\(stack.impl.flatMap))
        }

        /// Curried, point-free form of ``flatMap(_:)``.
        /// (=<<) :: (a -> t b) -> t a -> t b
        /// - Parameter fn: Continuation returning the next stack.
        /// - Returns: A function binding a stack to `fn`.
        static func bind<B: Sendable>(
            _ fn: @escaping @Sendable (A) -> \(selfB)
        ) -> @Sendable (\(selfA)) -> \(selfB) {
            { $0.flatMap(fn) }
        }

        /// Kleisli composition (left-to-right).
        /// (>=>) :: (a0 -> t a) -> (a -> t b) -> a0 -> t b
        /// - Parameters:
        ///   - fn1: The first step.
        ///   - fn2: The second step.
        /// - Returns: The composed step.
        static func kleisli<A0, B: Sendable>(
            _ fn1: @escaping @Sendable (A0) -> \(selfA),
            _ fn2: @escaping @Sendable (A) -> \(selfB)
        ) -> @Sendable (A0) -> \(selfB) {
            { fn1($0).flatMap(fn2) }
        }

        /// Kleisli composition (right-to-left).
        /// (<=<) :: (a -> t b) -> (a0 -> t a) -> a0 -> t b
        /// - Parameters:
        ///   - fn2: The second step.
        ///   - fn1: The first step.
        /// - Returns: The composed step.
        static func kleisliBack<A0, B: Sendable>(
            _ fn2: @escaping @Sendable (A) -> \(selfB),
            _ fn1: @escaping @Sendable (A0) -> \(selfA)
        ) -> @Sendable (A0) -> \(selfB) {
            { fn1($0).flatMap(fn2) }
        }
    }
    """
}

func liftExtension(_ stack: Stack) -> String {
    let lift = stack.outer.lift
    let shape = stack.inner.shape
    let elem = lift.elem
    let args = lift.ctx + shape.ctx.map { "\(elem).\($0)" } + ["\(elem).\(shape.value)"]
    let target = "\(stack.name)<\(args.joined(separator: ", "))>"
    var conditions = ["\(elem): \(shape.proto)"]
    for (param, arg) in zip(stack.params, args) where param.constraint != nil && !lift.ctx.contains(arg) {
        conditions.append("\(arg): \(param.constraint ?? "Sendable")")
    }
    if stack.outer == .reader || stack.outer == .stateful {
        conditions.append("\(lift.ctx[0]): Sendable")
    }
    return """
    // MARK: - Lifting

    public extension \(lift.ext) where \(conditions.joined(separator: ", ")) {
        /// Lifts this nested value into the ``\(stack.name)`` stack.
        var \(stack.outer.liftName): \(target) {
            \(target)(\(lift.convert(shape.convert)))
        }
    }
    """
}

// MARK: - Operator file

func operatorFile(_ stack: Stack) -> String {
    let ctx = stack.params.dropLast().map(\.sendableDeclaration)
    func generics(_ names: [String]) -> String { (ctx + names.map { "\($0): Sendable" }).joined(separator: ", ") }
    let kleisliGenerics = (ctx + ["A0", "A: Sendable", "B: Sendable"]).joined(separator: ", ")
    // Qualified: on Apple, FP declares Combine stacks with the same names (`PublisherTResult`, …).
    let fa = stack.applied("A", qualified: true)
    let fb = stack.applied("B", qualified: true)
    let tag = stack.name
    var ops = [
        """
        /// (<$>) :: (a -> b) -> \(tag) a -> \(tag) b
        public func <£> <\(generics(["A", "B"]))>(
            _ fn: @escaping @Sendable (A) -> B,
            _ fa: \(fa)
        ) -> \(fb) {
            fa.map(fn)
        }

        /// (<&>) :: \(tag) a -> (a -> b) -> \(tag) b
        public func <&> <\(generics(["A", "B"]))>(
            _ fa: \(fa),
            _ fn: @escaping @Sendable (A) -> B
        ) -> \(fb) {
            fn <£> fa
        }

        /// ($>) :: \(tag) a -> b -> \(tag) b
        public func £> <\(generics(["A", "B"]))>(
            _ fa: \(fa),
            _ value: B
        ) -> \(fb) {
            fa.map(const(value))
        }

        /// (<$) :: b -> \(tag) a -> \(tag) b
        public func <£ <\(generics(["A", "B"]))>(
            _ value: B,
            _ fa: \(fa)
        ) -> \(fb) {
            fa £> value
        }

        /// (<*>) :: \(tag) (a -> b) -> \(tag) a -> \(tag) b
        public func <*> <\(generics(["A", "B"]))>(
            _ ff: \(stack.applied("@Sendable (A) -> B", qualified: true)),
            _ fa: \(fa)
        ) -> \(fb) {
            \(fb).apply(ff, fa)
        }

        /// (*>) :: \(tag) a -> \(tag) b -> \(tag) b
        public func *> <\(generics(["A", "B"]))>(
            _ lhs: \(fa),
            _ rhs: \(fb)
        ) -> \(fb) {
            lhs.seqRight(rhs)
        }

        /// (<*) :: \(tag) a -> \(tag) b -> \(tag) a
        public func <* <\(generics(["A", "B"]))>(
            _ lhs: \(fa),
            _ rhs: \(fb)
        ) -> \(fa) {
            lhs.seqLeft(rhs)
        }
        """
    ]
    if stack.kind == .monad {
        ops.append("""
        /// (>>=) :: \(tag) a -> (a -> \(tag) b) -> \(tag) b
        public func >>- <\(generics(["A", "B"]))>(
            _ fa: \(fa),
            _ fn: @escaping @Sendable (A) -> \(fb)
        ) -> \(fb) {
            fa.flatMap(fn)
        }

        /// (=<<) :: (a -> \(tag) b) -> \(tag) a -> \(tag) b
        public func -<< <\(generics(["A", "B"]))>(
            _ fn: @escaping @Sendable (A) -> \(fb),
            _ fa: \(fa)
        ) -> \(fb) {
            fa >>- fn
        }

        /// (>=>) :: (a0 -> \(tag) a) -> (a -> \(tag) b) -> a0 -> \(tag) b
        public func >=> <\(kleisliGenerics)>(
            _ fn1: @escaping @Sendable (A0) -> \(fa),
            _ fn2: @escaping @Sendable (A) -> \(fb)
        ) -> @Sendable (A0) -> \(fb) {
            \(fa).kleisli(fn1, fn2)
        }

        /// (<=<) :: (a -> \(tag) b) -> (a0 -> \(tag) a) -> a0 -> \(tag) b
        public func <=< <\(kleisliGenerics)>(
            _ fn2: @escaping @Sendable (A) -> \(fb),
            _ fn1: @escaping @Sendable (A0) -> \(fa)
        ) -> @Sendable (A0) -> \(fb) {
            fn1 >=> fn2
        }
        """)
    }
    if stack.composes(.alternative) {
        ops.append("""
        /// (<|>) :: \(tag) a -> \(tag) a -> \(tag) a
        public func <|> <\(generics(["A"]))>(
            _ lhs: \(fa),
            _ rhs: @autoclosure @escaping @Sendable () -> \(fa)
        ) -> \(fa) {
            \(fa).alt(lhs, rhs())
        }
        """)
    }
    let imports = ["CoreFP", "CoreFPOperators", "DataStructure", "ReactiveConcurrency", "ReactiveConcurrencyTransformers"]
    return file(imports: imports, body: ops.joined(separator: "\n\n"))
}

// MARK: - Coverage report

func coverageReport() -> String {
    let capabilities = Capability.allCases
    var lines = [
        "# Transformer capability coverage",
        "",
        "Generated by `Scripts/GenerateTransformers.swift`; do not edit. Regenerate with",
        "`swift Scripts/GenerateTransformers.swift` from the package root. The rules are FP's (FP#127);",
        "this table covers ReactiveConcurrency's stacks (#43).",
        "",
        "✓ emitted · `·` doesn't compose",
        "",
        "## Rules",
        ""
    ]
    for capability in capabilities {
        lines.append("- **\(capability.rawValue)** (\(capability.members)): \(capability.rule).")
    }
    lines += [
        "",
        "Streams: `<|>` through a stream layer is concatenation (`Publisher.alt`, `DeferredStream.alt`), lawful",
        "with the concat bind. `zip` on a stack with a stream layer pairs that stream positionally (like",
        "`Publisher.zip`), unlike `<*>`, which is the cartesian product.",
        "",
        "## Stacks",
        "",
        "| Stack | Kind | " + capabilities.map(\.rawValue).joined(separator: " | ") + " |",
        "|---|---|" + capabilities.map { _ in "---" }.joined(separator: "|") + "|"
    ]
    for stack in inventory.sorted(by: { $0.name < $1.name }) {
        let kind = stack.kind == .monad ? "monad" : "applicative"
        let cells = capabilities.map { stack.composes($0) ? "✓" : "·" }
        lines.append("| `\(stack.name)` | \(kind) | " + cells.joined(separator: " | ") + " |")
    }
    return lines.joined(separator: "\n") + "\n"
}

// MARK: - Main

let root = URL(fileURLWithPath: #filePath).deletingLastPathComponent().deletingLastPathComponent()
let fileManager = FileManager.default

func generatedDirectory(_ module: String) -> URL {
    root.appendingPathComponent("Sources/\(module)/Generated", isDirectory: true)
}

let names = inventory.map(\.name)
if Set(names).count != names.count {
    FileHandle.standardError.write(Data("Duplicate stack in inventory\n".utf8))
    exit(1)
}

/// Every file the generator owns, by path relative to the package root.
var outputs: [String: String] = ["docs/transformer-coverage.md": coverageReport()]
for stack in inventory {
    outputs["Sources/ReactiveConcurrencyTransformers/Generated/\(stack.name).swift"] = structFile(stack)
    outputs["Sources/ReactiveConcurrencyOperators/Generated/\(stack.name)+Operators.swift"] = operatorFile(stack)
}

let generatedModules = ["ReactiveConcurrencyTransformers", "ReactiveConcurrencyOperators"]

if CommandLine.arguments.contains("--check") {
    // CI: the checked-in output must be exactly what the templates produce.
    var problems: [String] = []
    for (path, content) in outputs.sorted(by: { $0.key < $1.key }) {
        let onDisk = try? String(contentsOf: root.appendingPathComponent(path), encoding: .utf8)
        if onDisk != content { problems.append("stale: \(path)") }
    }
    for module in generatedModules {
        let directory = generatedDirectory(module)
        let files = (try? fileManager.contentsOfDirectory(atPath: directory.path)) ?? []
        for file in files where outputs["Sources/\(module)/Generated/\(file)"] == nil {
            problems.append("not generated: Sources/\(module)/Generated/\(file)")
        }
    }
    if problems.isEmpty {
        print("Generated output is current (\(inventory.count) stacks).")
    } else {
        FileHandle.standardError
            .write(Data((problems + ["Run `swift Scripts/GenerateTransformers.swift`."]).joined(separator: "\n").utf8 + Data("\n".utf8)))
        exit(1)
    }
} else {
    for module in generatedModules {
        let directory = generatedDirectory(module)
        try? fileManager.removeItem(at: directory)
        try fileManager.createDirectory(at: directory, withIntermediateDirectories: true)
    }
    for (path, content) in outputs {
        try content.write(to: root.appendingPathComponent(path), atomically: true, encoding: .utf8)
    }
    print("Generated \(inventory.count) transformer stacks.")
}
