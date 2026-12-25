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
using FlinkNet.Tests.TestUtils;
using Xunit;

namespace FlinkNet.Tests.Runtime.Concurrent;

/// <summary>Tests for <see cref="ScheduledTask{T}"/> and <see cref="PeriodicTask"/>.</summary>
public sealed class ScheduledTaskTest : IDisposable
{
    private readonly TimerThread _timer = new("test-timer");

    public void Dispose() => _timer.Dispose();

    /// <summary>The executor may only run an action later, for example because its thread is busy.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ATaskCanBeCancelledWhenItIsAlreadyDue(bool isPeriodic)
    {
        var due = new TaskCompletionSource<Action>();
        int runs = 0;
        ScheduledTask task;
        if (isPeriodic)
        {
            task = new PeriodicTask(
                    () => runs++, due.SetResult, _timer, TimeSpan.FromHours(1), isFixedRate: true)
                .Start(TimeSpan.Zero);
        }
        else
        {
            task = ScheduledTask.Create(() => runs++, due.SetResult);
            _timer.TryAdd(task, TimeSpan.Zero);
        }
        Action run = await due.Task.OrTimeout();

        Assert.True(task.Cancel());
        Assert.False(task.Cancel());
        run();

        Assert.Equal(0, runs);
        Assert.True(task.Completion.IsCanceled);
    }
}
