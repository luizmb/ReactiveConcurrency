// SPDX-License-Identifier: Apache-2.0

// The non-lawful flattenings, as on `Publisher`. `flatMap` (concat) is the bind; these trade its
// order for concurrency, recency or exclusivity. A `DeferredStream` can't fail, so each delegates
// to the `Publisher<_, Never>` operator through the cheap bridges and shares its scheduling.

public extension DeferredStream {
    /// Maps each element to a stream and merges all of their elements, with unbounded concurrency
    /// (Rx's `mergeMap`). Elements come in arrival order; for source order, use ``flatMap(_:)->DeferredStream<B>``.
    /// - Parameter transform: Maps each element to an inner stream.
    /// - Returns: The inner streams' elements, merged.
    func mergeMap<B: Sendable>(_ transform: @escaping @Sendable (Element) -> DeferredStream<B>) -> DeferredStream<B> {
        eraseToPublisher()
            .mergeMap { transform($0).eraseToPublisher() }
            .values
    }

    /// Maps each element to a stream and merges their elements, running at most `maxConcurrent`
    /// inner streams at once. The upstream waits while all slots are taken. A bound below 1 is
    /// treated as 1, which is ``flatMap(_:)->DeferredStream<B>``.
    /// - Parameters:
    ///   - maxConcurrent: The maximum number of inner streams running at once (at least 1).
    ///   - transform: Maps each element to an inner stream.
    /// - Returns: The inner streams' elements, merged.
    func mergeMap<B: Sendable>(
        maxConcurrent: Int,
        _ transform: @escaping @Sendable (Element) -> DeferredStream<B>
    ) -> DeferredStream<B> {
        eraseToPublisher()
            .mergeMap(maxConcurrent: maxConcurrent) { transform($0).eraseToPublisher() }
            .values
    }

    /// Maps each element to a stream and emits only the latest one's elements: a new element
    /// cancels the running inner stream (Rx's `switchMap`). The result finishes once the upstream
    /// and the latest inner stream have.
    /// - Parameter transform: Maps each element to an inner stream.
    /// - Returns: The latest inner stream's elements.
    func switchMap<B: Sendable>(_ transform: @escaping @Sendable (Element) -> DeferredStream<B>) -> DeferredStream<B> {
        eraseToPublisher()
            .switchMap { transform($0).eraseToPublisher() }
            .values
    }

    /// Maps each element to a stream, ignoring elements that arrive while an inner stream is still
    /// running (Rx's `exhaustMap`): "ignore taps while the request is in flight". The result
    /// finishes once the upstream and the running inner stream have.
    /// - Parameter transform: Maps each element to an inner stream.
    /// - Returns: The elements of the inner streams that ran.
    func exhaustMap<B: Sendable>(_ transform: @escaping @Sendable (Element) -> DeferredStream<B>) -> DeferredStream<B> {
        eraseToPublisher()
            .exhaustMap { transform($0).eraseToPublisher() }
            .values
    }
}
