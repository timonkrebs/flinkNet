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

namespace FlinkNet.Runtime.Rpc.Local;

/// <summary>
/// Executes actions in the threads of an RPC service. Once the service is closed, all actions that are still
/// scheduled are cancelled, and so is every further one.
///
/// <para>PORT NOTE: in Java, whoever waits for an action that is still scheduled then waits forever, and
/// scheduling a further one fails. Moreover, Java executes an action only once if the delay between two
/// executions is zero, which is an error here.</para>
/// </summary>
/// <param name="dispatcher">The threads</param>
/// <param name="timer">Waits until the actions are due</param>
internal sealed class LocalScheduledExecutor(RpcDispatcher dispatcher, TimerThread timer) : IScheduledExecutor
{
    public void Execute(Action command) => dispatcher.Execute(command);

    public IScheduledFuture Schedule(Action command, TimeSpan delay) =>
        Schedule(ScheduledTask.Create(command, dispatcher.Execute), delay);

    public IScheduledFuture<T> Schedule<T>(Func<T> callable, TimeSpan delay)
    {
        ArgumentNullException.ThrowIfNull(callable);
        return Schedule(new ScheduledTask<T>(callable, dispatcher.Execute), delay);
    }

    public IScheduledFuture ScheduleAtFixedRate(Action command, TimeSpan initialDelay, TimeSpan period) =>
        SchedulePeriodically(command, initialDelay, period, isFixedRate: true);

    public IScheduledFuture ScheduleWithFixedDelay(Action command, TimeSpan initialDelay, TimeSpan delay) =>
        SchedulePeriodically(command, initialDelay, delay, isFixedRate: false);

    private TTask Schedule<TTask>(TTask task, TimeSpan delay)
        where TTask : ScheduledTask
    {
        if (!timer.TryAdd(task, delay))
        {
            task.Cancel();
        }
        return task;
    }

    private PeriodicTask SchedulePeriodically(
        Action command, TimeSpan initialDelay, TimeSpan period, bool isFixedRate)
    {
        ArgumentNullException.ThrowIfNull(command);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(period, TimeSpan.Zero);
        return new PeriodicTask(command, dispatcher.Execute, timer, period, isFixedRate).Start(initialDelay);
    }
}
