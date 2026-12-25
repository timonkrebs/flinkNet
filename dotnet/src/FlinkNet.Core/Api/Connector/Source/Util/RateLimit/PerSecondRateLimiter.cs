/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

using FlinkNet.Annotations;

namespace FlinkNet.Api.Connector.Source.Util.RateLimit;

/// <summary>
/// An implementation of <see cref="IRateLimiter{TSplit}"/> that limits the number of events per second.
///
/// <para>The events that have been possible, but not requested, are available later, up to the number of
/// events of one second. A request is granted at once if no earlier request has to be compensated, however
/// large it is. The next request waits for it.</para>
///
/// <para>PORT NOTE: takes the place of Java's <c>GuavaRateLimiter</c>, since Guava is a Java library. The
/// requests are granted at the same time as by Guava's <c>RateLimiter</c>, but without a thread that
/// waits.</para>
/// </summary>
[Internal]
public sealed class PerSecondRateLimiter : IRateLimiter<ISourceSplit>
{
    // The longest delay that Task.Delay supports (about 50 days).
    private const double MaxDelayMillis = uint.MaxValue - 1;

    private readonly TimeProvider _timeProvider;
    private readonly long _startTimestamp;
    private readonly double _microsPerEvent;
    private readonly double _maxStoredEvents;

    private double _storedEvents;

    // The time of the next grant, in microseconds since the start.
    private long _nextGrantMicros;

    /// <summary>
    /// Instantiates a new rate limiter.
    /// </summary>
    /// <param name="maxPerSecond">The number of events per second.</param>
    public PerSecondRateLimiter(double maxPerSecond)
        : this(maxPerSecond, TimeProvider.System)
    {
    }

    internal PerSecondRateLimiter(double maxPerSecond, TimeProvider timeProvider)
    {
        if (!(maxPerSecond > 0))
        {
            throw new ArgumentException("rate must be positive");
        }
        _timeProvider = timeProvider;
        _startTimestamp = timeProvider.GetTimestamp();
        _microsPerEvent = 1_000_000 / maxPerSecond;
        _maxStoredEvents = maxPerSecond;
    }

    /// <inheritdoc/>
    public Task Acquire(int numberOfEvents)
    {
        if (numberOfEvents <= 0)
        {
            throw new ArgumentException($"Requested permits ({numberOfEvents}) must be positive");
        }

        long nowMicros = _timeProvider.GetElapsedTime(_startTimestamp).Ticks / TimeSpan.TicksPerMicrosecond;
        if (nowMicros > _nextGrantMicros)
        {
            double newEvents = (nowMicros - _nextGrantMicros) / _microsPerEvent;
            _storedEvents = Math.Min(_maxStoredEvents, _storedEvents + newEvents);
            _nextGrantMicros = nowMicros;
        }
        long waitMicros = _nextGrantMicros - nowMicros;

        double fromStored = Math.Min(numberOfEvents, _storedEvents);
        _storedEvents -= fromStored;
        long nextWaitMicros = long.CreateSaturating((numberOfEvents - fromStored) * _microsPerEvent);
        _nextGrantMicros = long.CreateSaturating((Int128)_nextGrantMicros + nextWaitMicros);

        return waitMicros == 0 ? Task.CompletedTask : Delay(waitMicros);
    }

    private async Task Delay(long micros)
    {
        // Task.Delay ignores fractions of a millisecond.
        for (double millis = Math.Ceiling(micros / 1000.0); millis > 0; millis -= MaxDelayMillis)
        {
            await Task.Delay(TimeSpan.FromMilliseconds(Math.Min(millis, MaxDelayMillis)), _timeProvider)
                .ConfigureAwait(false);
        }
    }
}
