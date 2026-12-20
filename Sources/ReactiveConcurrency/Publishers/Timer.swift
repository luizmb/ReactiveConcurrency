// SPDX-License-Identifier: Apache-2.0

import Hourglass

public extension Publisher {
    /// Emits the current clock instant repeatedly at `interval` cadence.
    /// The first tick fires after one full `interval` from subscription time.
    /// Backed by Hourglass's `timerSequence`; restarts on each subscription (cold).
    static func timer<C: Clock & Sendable>(
        every interval: C.Instant.Duration,
        clock: C
    ) -> Publisher<C.Instant, Never> {
        DeferredStream { timerSequence(every: interval, clock: clock) }.eraseToPublisher()
    }
}

public extension Publisher where Failure == Never {
    /// Emits the clock's current instant once, then finishes.
    ///
    /// The clock is read when a subscription starts, not when the publisher is built, so a pipeline
    /// assembled ahead of time still sees the time it runs at. Each subscription reads it again
    /// (cold). With ``timer(every:clock:)`` it makes "now, then every interval":
    ///
    /// ```swift
    /// Publisher<ContinuousClock.Instant, Never>.now(clock: clock)
    ///     .append(.timer(every: .seconds(5), clock: clock))
    /// ```
    /// - Parameter clock: The clock to read.
    /// - Returns: A publisher of one instant, `clock.now` at subscription.
    static func now<C: Clock & Sendable>(clock: C) -> Publisher<C.Instant, Never> where Output == C.Instant {
        Publisher { continuation in continuation.yield(clock.now) }
    }
}
