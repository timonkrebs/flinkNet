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

using System.Diagnostics;
using FlinkNet.Annotations;

namespace FlinkNet.Util.Clocks;

/// <summary>
/// A clock that returns the time of the system / process.
///
/// <para>This clock uses <see cref="DateTimeOffset.UtcNow"/> for <i>absolute time</i> and
/// <see cref="Stopwatch.GetTimestamp"/> for <i>relative time</i>.</para>
///
/// <para>This SystemClock exists as a singleton instance.</para>
/// </summary>
[PublicEvolving]
public sealed class SystemClock : Clock
{
    public static readonly SystemClock Instance = new();

    private const long NanosPerSecond = 1_000_000_000;

    private SystemClock()
    {
    }

    public override long AbsoluteTimeMillis() => DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();

    public override long RelativeTimeMillis() => RelativeTimeNanos() / 1_000_000;

    public override long RelativeTimeNanos()
    {
        // the length of a tick depends on the platform; whole seconds are converted on their own, since
        // all ticks at once could overflow
        (long seconds, long ticks) = Math.DivRem(Stopwatch.GetTimestamp(), Stopwatch.Frequency);
        return (seconds * NanosPerSecond) + (ticks * NanosPerSecond / Stopwatch.Frequency);
    }
}
