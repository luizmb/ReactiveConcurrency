// SPDX-License-Identifier: Apache-2.0

import Hourglass

public extension Publisher {
    /// Emits the current clock instant repeatedly at `interval` cadence.
    ///
    /// By default the first tick fires after one full `interval` from subscription time; with
    /// `firstTick: .immediately` it fires at once, carrying `clock.now` at subscription, and the
    /// following ticks keep the cadence from that instant ("now, then every interval").
    /// Backed by Hourglass's `timerSequence`; restarts on each subscription (cold).
    ///
    /// ```swift
    /// Publisher<ContinuousClock.Instant, Never>.timer(every: .seconds(5), clock: clock, firstTick: .immediately)
    /// ```
    /// - Parameters:
    ///   - interval: The time between ticks.
    ///   - clock: The clock that measures the interval and supplies the instants.
    ///   - firstTick: When the first tick fires: `.afterInterval` (the default) or `.immediately`.
    /// - Returns: A publisher of clock instants, one per tick, that never finishes.
    static func timer<C: Clock & Sendable>(
        every interval: C.Instant.Duration,
        clock: C,
        firstTick: FirstTick = .afterInterval
    ) -> Publisher<C.Instant, Never> {
        DeferredStream { timerSequence(every: interval, clock: clock, firstTick: firstTick) }.eraseToPublisher()
    }
}

public extension Publisher where Failure == Never {
    /// Emits the clock's current instant once, then finishes.
    ///
    /// The clock is read when a subscription starts, not when the publisher is built, so a pipeline
    /// assembled ahead of time still sees the time it runs at. Each subscription reads it again
    /// (cold). For "now, then every interval", use ``timer(every:clock:firstTick:)`` with
    /// `firstTick: .immediately`.
    /// - Parameter clock: The clock to read.
    /// - Returns: A publisher of one instant, `clock.now` at subscription.
    static func now<C: Clock & Sendable>(clock: C) -> Publisher<C.Instant, Never> where Output == C.Instant {
        Publisher { continuation in continuation.yield(clock.now) }
    }
}
