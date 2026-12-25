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

using FlinkNet.Runtime.Concurrent;
using FlinkNet.Util.Concurrent;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Runtime.Rpc;

/// <summary>Executor which executes actions in the main thread context.</summary>
/// <param name="gateway">Executes an action in the main thread</param>
/// <param name="mainThreadCheck">Fails if it is not called in the main thread</param>
/// <param name="endpointId">The endpoint to which the main thread belongs</param>
internal sealed class MainThreadExecutor(
    IMainThreadExecutable gateway, Action mainThreadCheck, string endpointId)
    : IComponentMainThreadExecutor, IDisposable
{
    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(MainThreadExecutor));

    /// <summary>
    /// The main scheduled executor manages the scheduled tasks and sends them to the gateway when they should
    /// be executed.
    /// </summary>
    private readonly TimerThread _mainScheduledExecutor = new(endpointId + "-main-scheduler");

    public void Execute(Action command) => gateway.RunAsync(command);

    /// <summary>
    /// Sends the command to the gateway after the given delay.
    ///
    /// <para>PORT NOTE: if the endpoint is closed first, the command is cancelled. In Java, whoever waits for
    /// it waits forever.</para>
    /// </summary>
    /// <param name="command">the action to execute in the future</param>
    /// <param name="delay">the time from now to delay the execution</param>
    /// <returns>an <see cref="IScheduledFuture"/> representing the completion of the scheduled
    /// action</returns>
    public IScheduledFuture Schedule(Action command, TimeSpan delay) =>
        Schedule(ScheduledTask.Create(command, gateway.RunAsync), command, delay);

    /// <summary>
    /// Sends the function to the gateway after the given delay.
    /// </summary>
    /// <param name="callable">the function to execute</param>
    /// <param name="delay">the time from now to delay the execution</param>
    /// <typeparam name="T">result type of the function</typeparam>
    /// <returns>an <see cref="IScheduledFuture{T}"/> which holds the future value of the given
    /// function</returns>
    public IScheduledFuture<T> Schedule<T>(Func<T> callable, TimeSpan delay)
    {
        ArgumentNullException.ThrowIfNull(callable);
        return Schedule(new ScheduledTask<T>(callable, gateway.RunAsync), callable, delay);
    }

    public IScheduledFuture ScheduleAtFixedRate(Action command, TimeSpan initialDelay, TimeSpan period) =>
        throw new NotSupportedException("Not implemented because the method is currently not required.");

    public IScheduledFuture ScheduleWithFixedDelay(Action command, TimeSpan initialDelay, TimeSpan delay) =>
        throw new NotSupportedException("Not implemented because the method is currently not required.");

    public void AssertRunningInMainThread() => mainThreadCheck();

    /// <summary>Stops the timer and cancels all the pending tasks.</summary>
    public void Dispose() => _mainScheduledExecutor.Dispose();

    /// <summary>
    /// Validate whether the scheduled executor is closed.
    /// </summary>
    /// <returns>true if the scheduled executor is shutdown, otherwise false</returns>
    internal bool ValidateScheduledExecutorClosed() => _mainScheduledExecutor.IsClosed;

    private TTask Schedule<TTask>(TTask task, Delegate command, TimeSpan delay)
        where TTask : ScheduledTask
    {
        if (!_mainScheduledExecutor.TryAdd(task, delay))
        {
            Log.LogWarning(
                "The scheduled executor service is shutdown and ignores the command {Command}",
                command.Method);
            task.Cancel();
        }
        return task;
    }
}
