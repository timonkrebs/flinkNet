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

namespace FlinkNet.Streaming.Api.Operators;

/// <summary>
/// Interface for working with time and timers.
///
/// <para>This is the internal version of <see cref="ITimerService"/> that allows to specify a key and a
/// namespace to which timers should be scoped.</para>
/// </summary>
/// <typeparam name="TNamespace">Type of the namespace to which timers are scoped.</typeparam>
[Internal]
public interface IInternalTimerService<TNamespace>
{
    /// <summary>Returns the current processing time.</summary>
    long CurrentProcessingTime();

    /// <summary>Returns the current event-time watermark.</summary>
    long CurrentWatermark();

    /// <summary>Initialize watermark after restore.</summary>
    void InitializeWatermark(long watermark);

    /// <summary>Registers a timer to be fired when processing time passes the given time. The namespace you
    /// pass here will be provided when the timer fires.</summary>
    void RegisterProcessingTimeTimer(TNamespace ns, long time);

    /// <summary>Deletes the timer for the given key and namespace.</summary>
    void DeleteProcessingTimeTimer(TNamespace ns, long time);

    /// <summary>Registers a timer to be fired when event time watermark passes the given time. The namespace
    /// you pass here will be provided when the timer fires.</summary>
    void RegisterEventTimeTimer(TNamespace ns, long time);

    /// <summary>Deletes the timer for the given key and namespace.</summary>
    void DeleteEventTimeTimer(TNamespace ns, long time);

    /// <summary>Performs an action for each registered timer. The timer service will set the key context for
    /// the timers key before invoking the action.</summary>
    void ForEachEventTimeTimer(Action<TNamespace, long> consumer);

    /// <summary>Performs an action for each registered timer. The timer service will set the key context for
    /// the timers key before invoking the action.</summary>
    void ForEachProcessingTimeTimer(Action<TNamespace, long> consumer);
}
