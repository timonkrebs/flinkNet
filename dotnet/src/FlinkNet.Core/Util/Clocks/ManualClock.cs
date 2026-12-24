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

namespace FlinkNet.Util.Clocks;

/// <summary>
/// A <see cref="Clock"/> implementation which allows to advance time manually.
///
/// <para>PORT NOTE: Java's <c>advanceTime(long, TimeUnit)</c> is left out, since .NET has no
/// <c>TimeUnit</c>. A <see cref="TimeSpan"/> can be created from every unit.</para>
/// </summary>
[PublicEvolving]
public sealed class ManualClock : Clock
{
    private long _currentTime;

    public ManualClock()
        : this(0)
    {
    }

    /// <param name="startTime">The time at which the clock starts, in nanoseconds.</param>
    public ManualClock(long startTime)
    {
        _currentTime = startTime;
    }

    public override long AbsoluteTimeMillis() => RelativeTimeNanos() / 1_000_000L;

    public override long RelativeTimeMillis() => RelativeTimeNanos() / 1_000_000L;

    public override long RelativeTimeNanos() => Interlocked.Read(ref _currentTime);

    /// <summary>Advances the time by the given duration. Time can also move backwards by supplying a
    /// negative value. This method performs no overflow check.</summary>
    /// <exception cref="OverflowException">If the duration has too many nanoseconds for a
    /// <c>long</c>.</exception>
    public void AdvanceTime(TimeSpan duration) =>
        Interlocked.Add(ref _currentTime, TimeUtils.ToNanos(duration));
}
