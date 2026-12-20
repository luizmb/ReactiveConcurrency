# Combining Publishers

Bring several streams together — interleave, pair, flatten, and concatenate.

## Overview

Combining operators take more than one ``Publisher`` and weave them into a single stream. Choosing
the right one comes down to *how* you want values from the sources related in time. All of them
preserve the pure, lazy model from <doc:CoreConcepts>: nothing runs until you subscribe.

### merge, combineLatest, zip — the three shapes

These three are the ones people confuse, so hold them side by side:

- **`merge`** — same-typed sources interleaved in arrival order. No pairing; every value passes
  through as-is.
- **`combineLatest`** — re-emits whenever *any* source emits, pairing each new value with the
  *latest* value from the others. Needs every source to have emitted at least once.
- **`zip`** — pairs values *index-by-index* (positional, ZipList-style) and finishes with the
  shortest source. No value is ever paired twice.

```swift
// merge — interleave same-typed streams
let a = [1, 3].publisher               // Publisher<Int, Never>
let b = [2, 4].publisher               // Publisher<Int, Never>
a.merge(with: b)                       // Publisher<Int, Never>   → 1, 2, 3, 4 (interleaved)
a.merge(with: b, [5, 6].publisher)     // 2- and 3-arity overloads exist
Publisher.merge([a, b])                // …or an array of sources
```

```swift
// combineLatest — pair with the latest of each
let ints = PassthroughSubject<Int, Never>()
let strs = PassthroughSubject<String, Never>()
ints.eraseToPublisher()
    .combineLatest(strs.eraseToPublisher())   // Publisher<(Int, String), Never>
    .map { "\($0)\($1)" }                     // Publisher<String, Never>
// ints=1, strs="a" → "1a";  ints=2 → "2a";  strs="b" → "2b"
```

```swift
// zip — positional pairing, truncates to the shortest
let nums = [1, 2, 3, 4].publisher             // Publisher<Int, Never>
let tags = ["a", "b", "c"].publisher          // Publisher<String, Never>
nums.zip(tags)                                // Publisher<(Int, String), Never> → (1,"a"),(2,"b"),(3,"c")
nums.zip(tags) { "\($0)\($1)" }               // Publisher<String, Never>        → "1a","2b","3c"
```

Both `combineLatest` and `zip` offer 2-, 3-, and 4-source arities that yield typed tuples, plus a
transform-closure overload that maps the tuple in place. `zip` is positional and truncating; the
applicative (`<*>`, `liftA2Publisher`) is the cartesian product instead, consistent with `>>-` (see
<doc:FunctionalAlgebra>).

### flatMap, and the concurrent flattenings

`flatMap` maps each value to a *new* publisher and concatenates the results: each inner publisher
runs to completion before the next starts, so the output keeps the source order and the monad laws
hold. It is the same bind as `>>-`. Upstream isn't read while an inner publisher runs, which is
natural backpressure.

Running inner publishers concurrently is a different operation, and not a lawful bind, so it has its
own names:

| Operator | Inner publishers | Output order |
|---|---|---|
| `flatMap` | one at a time | source order |
| `mergeMap` / `mergeMap(maxConcurrent:)` | concurrently (bounded) | arrival order |
| `switchMap` / `switchToLatest()` | a new value cancels the running inner | latest only |
| `exhaustMap` | values are ignored while an inner runs | first wins |

`mergeMap` is Combine's `flatMap`. Its bound costs nothing up front, so `Int.max` behaves like the
unbounded form, and a bound below 1 is treated as 1. Merging reorders even one-element inners,
because each runs in its own task: to collapse a `Publisher<Result<T, E>, Never>` into the failure
channel, use `dematerialize()`, not a flattening. `DeferredStream` has the same `mergeMap`,
`switchMap` and `exhaustMap`, next to its concat `flatMap`.

```swift
[1, 2].publisher                                          // Publisher<Int, Never>
    .flatMap { n in [n * 10, n * 10 + 1].publisher }      // → 10, 11, 20, 21 (in order)

requests.publisher
    .mergeMap(maxConcurrent: 4) { req in fetch(req) }     // up to 4 at once, arrival order
```

### switchToLatest — cancel the previous inner

When you have a `Publisher` of `Publisher`s, `switchToLatest()` flattens it but *cancels* the
previous inner whenever a new one arrives. This is the classic search-as-you-type shape.

```swift
queries
    .map { query in search(query) }     // Publisher<Publisher<Result, F>, F>
    .switchToLatest()                   // Publisher<Result, F> — only the newest search survives
```

### prepend and append

`prepend`/`append` splice fixed values (or another publisher) before/after the stream.

```swift
[2, 3].publisher.prepend(0, 1)     // Publisher<Int, Never>   → 0, 1, 2, 3
[2, 3].publisher.append(4, 5)      // Publisher<Int, Never>   → 2, 3, 4, 5
[2, 3].publisher.prepend([1].publisher)   // publisher overloads too
```

For error propagation across combined sources, see <doc:HandlingErrors>; for time-aware combining
like `debounce` upstream of `combineLatest`, see <doc:ControllingTiming>.

## Topics

### Combining
- ``Publisher/combineLatest(_:)``
- ``Publisher/zip(_:)``
- ``Publisher/switchToLatest()``
- ``Publisher/flatMap(_:)-method``
- ``Publisher/mergeMap(_:)``
- ``Publisher/mergeMap(maxConcurrent:_:)``
- ``Publisher/switchMap(_:)``
- ``Publisher/exhaustMap(_:)``
- ``Publisher/materialize()``
- ``Publisher/dematerialize()``
