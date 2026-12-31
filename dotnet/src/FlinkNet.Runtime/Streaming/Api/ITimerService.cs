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

namespace FlinkNet.Streaming.Api;

/// <summary>Interface for working with time and timers.</summary>
[PublicEvolving]
public interface ITimerService
{
    /// <summary>Error string for <see cref="NotSupportedException"/> on registering timers.</summary>
    const string UnsupportedRegisterTimerMsg = "Setting timers is only supported on a keyed streams.";

    /// <summary>Error string for <see cref="NotSupportedException"/> on deleting timers.</summary>
    const string UnsupportedDeleteTimerMsg = "Deleting timers is only supported on a keyed streams.";

    /// <summary>Returns the current processing time.</summary>
    long CurrentProcessingTime();

    /// <summary>Returns the current event-time watermark.</summary>
    long CurrentWatermark();

    /// <summary>
    /// Registers a timer to be fired when processing time passes the given time.
    ///
    /// <para>Timers can internally be scoped to keys and/or windows. When you set a timer in a keyed context,
    /// such as in an operation on a <c>KeyedStream</c> then that context will also be active when you receive
    /// the timer notification.</para>
    /// </summary>
    void RegisterProcessingTimeTimer(long time);

    /// <summary>
    /// Registers a timer to be fired when the event time watermark passes the given time.
    ///
    /// <para>Timers can internally be scoped to keys and/or windows. When you set a timer in a keyed context,
    /// such as in an operation on a <c>KeyedStream</c> then that context will also be active when you receive
    /// the timer notification.</para>
    /// </summary>
    void RegisterEventTimeTimer(long time);

    /// <summary>
    /// Deletes the processing-time timer with the given trigger time. This method has only an effect if such
    /// a timer was previously registered and did not already expire.
    ///
    /// <para>Timers can internally be scoped to keys and/or windows. When you delete a timer, it is removed
    /// from the current keyed context.</para>
    /// </summary>
    void DeleteProcessingTimeTimer(long time);

    /// <summary>
    /// Deletes the event-time timer with the given trigger time. This method has only an effect if such a
    /// timer was previously registered and did not already expire.
    ///
    /// <para>Timers can internally be scoped to keys and/or windows. When you delete a timer, it is removed
    /// from the current keyed context.</para>
    /// </summary>
    void DeleteEventTimeTimer(long time);
}
