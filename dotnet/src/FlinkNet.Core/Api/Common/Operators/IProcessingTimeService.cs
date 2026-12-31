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
using FlinkNet.Util.Concurrent;

namespace FlinkNet.Api.Common.Operators;

/// <summary>
/// A service that allows to get the current processing time and register timers that will execute the given
/// <see cref="IProcessingTimeCallback"/> when firing.
/// </summary>
[PublicEvolving]
public interface IProcessingTimeService
{
    /// <summary>Returns the current processing time.</summary>
    long GetCurrentProcessingTime();

    /// <summary>
    /// Registers a task to be executed when (processing) time is <paramref name="timestamp"/>.
    /// </summary>
    /// <param name="timestamp">Time when the task is to be executed (in processing time)</param>
    /// <param name="target">The task to be executed</param>
    /// <returns>The future that represents the scheduled task. This always returns some future, even if the
    /// timer was shut down.</returns>
    IScheduledFuture RegisterTimer(long timestamp, IProcessingTimeCallback target);

    /// <summary>
    /// Registers a task to be executed when (processing) time is <paramref name="timestamp"/>.
    ///
    /// <para>PORT NOTE: a C# lambda expression cannot implement an
    /// <see cref="IProcessingTimeCallback"/>.</para>
    /// </summary>
    /// <param name="timestamp">Time when the task is to be executed (in processing time)</param>
    /// <param name="target">The task to be executed. It is invoked with the time for which it was
    /// registered.</param>
    /// <returns>The future that represents the scheduled task. This always returns some future, even if the
    /// timer was shut down.</returns>
    IScheduledFuture RegisterTimer(long timestamp, Action<long> target)
    {
        ArgumentNullException.ThrowIfNull(target);
        return RegisterTimer(timestamp, new ActionCallback(target));
    }

    /// <summary>A callback that can be registered via
    /// <see cref="RegisterTimer(long, IProcessingTimeCallback)"/>.</summary>
    [PublicEvolving]
    public interface IProcessingTimeCallback
    {
        /// <summary>
        /// This method is invoked with the time which the callback registered for.
        /// </summary>
        /// <param name="time">The time this callback was registered for.</param>
        void OnProcessingTime(long time);
    }

    /// <summary>A callback that invokes a lambda expression.</summary>
    internal sealed class ActionCallback(Action<long> target) : IProcessingTimeCallback
    {
        public void OnProcessingTime(long time) => target(time);
    }
}
