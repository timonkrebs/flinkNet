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

namespace FlinkNet.Runtime.State.Ttl;

/// <summary>Common functions related to State TTL.</summary>
public static class TtlUtils
{
    /// <summary>Whether state has expired.</summary>
    /// <param name="timestamp">When it was last accessed.</param>
    /// <param name="ttl">The time to live in milliseconds.</param>
    /// <param name="currentTimestamp">The current time.</param>
    public static bool IsExpired(long timestamp, long ttl, long currentTimestamp)
    {
        long ttlWithoutOverflow = timestamp > 0 ? Math.Min(long.MaxValue - timestamp, ttl) : ttl;
        return timestamp + ttlWithoutOverflow <= currentTimestamp;
    }

    /// <summary>The time to live in milliseconds.</summary>
    internal static long GetMilliseconds(TimeSpan timeToLive) =>
        timeToLive.Ticks / TimeSpan.TicksPerMillisecond;
}
