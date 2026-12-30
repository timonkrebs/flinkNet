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

namespace FlinkNet.Util.Concurrent;

/// <summary>
/// Executes actions in other threads, right away or at a later time.
/// </summary>
public interface IScheduledExecutor
{
    /// <summary>Executes the given command at some time in the future.</summary>
    /// <param name="command">the action to execute</param>
    void Execute(Action command);

    /// <summary>
    /// Executes the given command after the given delay.
    /// </summary>
    /// <param name="command">the action to execute in the future</param>
    /// <param name="delay">the time from now to delay the execution</param>
    /// <returns>an <see cref="IScheduledFuture"/> representing the completion of the scheduled
    /// action</returns>
    IScheduledFuture Schedule(Action command, TimeSpan delay);

    /// <summary>
    /// Executes the given function after the given delay. The result of the function is returned as an
    /// <see cref="IScheduledFuture{T}"/>.
    /// </summary>
    /// <param name="callable">the function to execute</param>
    /// <param name="delay">the time from now to delay the execution</param>
    /// <typeparam name="T">result type of the function</typeparam>
    /// <returns>an <see cref="IScheduledFuture{T}"/> which holds the future value of the given
    /// function</returns>
    IScheduledFuture<T> Schedule<T>(Func<T> callable, TimeSpan delay);

    /// <summary>
    /// Executes the given command periodically. The first execution is started after the
    /// <paramref name="initialDelay"/>, the second execution is started after <c>initialDelay + period</c>,
    /// the third after <c>initialDelay + 2 * period</c> and so on. The action is executed until either an
    /// execution fails, or the returned <see cref="IScheduledFuture"/> is cancelled.
    /// </summary>
    /// <param name="command">the action to be executed periodically</param>
    /// <param name="initialDelay">the time from now until the first execution is triggered</param>
    /// <param name="period">the time after which the next execution is triggered</param>
    /// <returns>an <see cref="IScheduledFuture"/> representing the periodic action. It never completes unless
    /// an execution of the given action fails or if it is cancelled</returns>
    IScheduledFuture ScheduleAtFixedRate(Action command, TimeSpan initialDelay, TimeSpan period);

    /// <summary>
    /// Executes the given command repeatedly with the given delay between the end of an execution and the
    /// start of the next execution. The action is executed repeatedly until either an exception occurs or if
    /// the returned <see cref="IScheduledFuture"/> is cancelled.
    /// </summary>
    /// <param name="command">the action to execute repeatedly</param>
    /// <param name="initialDelay">the time from now until the first execution is triggered</param>
    /// <param name="delay">the time between the end of the current and the start of the next
    /// execution</param>
    /// <returns>an <see cref="IScheduledFuture"/> representing the repeatedly executed action. It never
    /// completes unless the execution of the given action fails or if it is cancelled</returns>
    IScheduledFuture ScheduleWithFixedDelay(Action command, TimeSpan initialDelay, TimeSpan delay);
}
