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

using FlinkNet.Util.Clocks;
using FlinkNet.Util.Concurrent;
using IBaseProcessingTimeService = FlinkNet.Api.Common.Operators.IProcessingTimeService;

namespace FlinkNet.Streaming.Runtime.Tasks;

/// <summary>
/// Defines the current processing time and handles all related actions, such as register timers for tasks to
/// be executed in the future.
///
/// <para>The access to the time via <see cref="IBaseProcessingTimeService.GetCurrentProcessingTime"/> is
/// always available, regardless of whether the timer service has been shut down.</para>
/// </summary>
public interface IProcessingTimeService : IBaseProcessingTimeService
{
    /// <summary>The <see cref="FlinkNet.Util.Clocks.Clock"/> associated with this timer service.</summary>
    Clock Clock { get; }

    long IBaseProcessingTimeService.GetCurrentProcessingTime() => Clock.AbsoluteTimeMillis();

    /// <summary>
    /// Registers a task to be executed repeatedly at a fixed rate.
    ///
    /// <para>This call behaves similar to <see cref="IScheduledExecutor.ScheduleAtFixedRate"/>.</para>
    /// </summary>
    /// <param name="callback">to be executed after the initial delay and then after each period</param>
    /// <param name="initialDelay">initial delay to start executing callback, in milliseconds</param>
    /// <param name="period">after the initial delay after which the callback is executed, in
    /// milliseconds</param>
    /// <returns>Scheduled future representing the task to be executed repeatedly</returns>
    IScheduledFuture ScheduleAtFixedRate(IProcessingTimeCallback callback, long initialDelay, long period);

    /// <summary>
    /// Registers a task to be executed repeatedly at a fixed rate.
    ///
    /// <para>PORT NOTE: a C# lambda expression cannot implement an
    /// <see cref="IBaseProcessingTimeService.IProcessingTimeCallback"/>.</para>
    /// </summary>
    /// <param name="callback">to be executed after the initial delay and then after each period. It is
    /// invoked with the time for which it was registered.</param>
    /// <param name="initialDelay">initial delay to start executing callback, in milliseconds</param>
    /// <param name="period">after the initial delay after which the callback is executed, in
    /// milliseconds</param>
    /// <returns>Scheduled future representing the task to be executed repeatedly</returns>
    IScheduledFuture ScheduleAtFixedRate(Action<long> callback, long initialDelay, long period)
    {
        ArgumentNullException.ThrowIfNull(callback);
        return ScheduleAtFixedRate(new ActionCallback(callback), initialDelay, period);
    }

    /// <summary>
    /// Registers a task to be executed repeatedly with a fixed delay.
    ///
    /// <para>This call behaves similar to <see cref="IScheduledExecutor.ScheduleWithFixedDelay"/>.</para>
    /// </summary>
    /// <param name="callback">to be executed after the initial delay and then after each period</param>
    /// <param name="initialDelay">initial delay to start executing callback, in milliseconds</param>
    /// <param name="period">after the initial delay after which the callback is executed, in
    /// milliseconds</param>
    /// <returns>Scheduled future representing the task to be executed repeatedly</returns>
    IScheduledFuture ScheduleWithFixedDelay(IProcessingTimeCallback callback, long initialDelay, long period);

    /// <summary>
    /// Registers a task to be executed repeatedly with a fixed delay.
    ///
    /// <para>PORT NOTE: a C# lambda expression cannot implement an
    /// <see cref="IBaseProcessingTimeService.IProcessingTimeCallback"/>.</para>
    /// </summary>
    /// <param name="callback">to be executed after the initial delay and then after each period. It is
    /// invoked with the time for which it was registered.</param>
    /// <param name="initialDelay">initial delay to start executing callback, in milliseconds</param>
    /// <param name="period">after the initial delay after which the callback is executed, in
    /// milliseconds</param>
    /// <returns>Scheduled future representing the task to be executed repeatedly</returns>
    IScheduledFuture ScheduleWithFixedDelay(Action<long> callback, long initialDelay, long period)
    {
        ArgumentNullException.ThrowIfNull(callback);
        return ScheduleWithFixedDelay(new ActionCallback(callback), initialDelay, period);
    }

    /// <summary>
    /// This method puts the service into a state where it does not register new timers, but returns for each
    /// call to <see cref="IBaseProcessingTimeService.RegisterTimer(long, IProcessingTimeCallback)"/> or
    /// <see cref="ScheduleAtFixedRate(IProcessingTimeCallback, long, long)"/> a "mock" future and the "mock"
    /// future will be never completed. Furthermore, the timers registered before are prevented from firing,
    /// but the timers in running are allowed to finish.
    ///
    /// <para>If no timer is running, the quiesce-completed future is immediately completed and returned.
    /// Otherwise, the future returned will be completed when all running timers have finished.</para>
    /// </summary>
    Task Quiesce();
}
