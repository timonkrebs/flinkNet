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

using FlinkNet.Streaming.Runtime.Tasks;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Util.Concurrent;
using Xunit;
using IBaseProcessingTimeService = FlinkNet.Api.Common.Operators.IProcessingTimeService;

namespace FlinkNet.Tests.Streaming.Runtime.Tasks;

/// <summary>Tests for <see cref="ProcessingTimeServiceImpl"/>.</summary>
public sealed class ProcessingTimeServiceImplTest : IDisposable
{
    private readonly SystemProcessingTimeService _timerService = new(_ => { });

    /// <summary>As an interface, so that it can be used with lambda expressions.</summary>
    private readonly IProcessingTimeService _processingTimeService;

    public ProcessingTimeServiceImplTest() =>
        _processingTimeService = new ProcessingTimeServiceImpl(_timerService, callback => callback);

    public void Dispose() => _timerService.ShutdownService();

    [Fact]
    public async Task TestTimerRegistrationAndCancellation()
    {
        // test RegisterTimer() and cancellation
        IScheduledFuture neverFiredTimer = _processingTimeService.RegisterTimer(long.MaxValue, _ => { });
        Assert.Equal(1, _timerService.NumTasksScheduled);
        Assert.True(neverFiredTimer.Cancel());
        Assert.True(neverFiredTimer.Completion.IsCanceled);
        Assert.Equal(0, _timerService.NumTasksScheduled);

        bool isFired = false;
        IScheduledFuture firedTimer = _processingTimeService.RegisterTimer(0, _ => isFired = true);
        await firedTimer.Completion.OrTimeout();
        Assert.True(isFired);
        Assert.False(firedTimer.Completion.IsCanceled);

        // test ScheduleAtFixedRate() and cancellation
        var periodicTimerFuture = new TaskCompletionSource();
        IScheduledFuture periodicTimer = _processingTimeService.ScheduleAtFixedRate(
            _ => periodicTimerFuture.SetResult(), 0, long.MaxValue);
        await periodicTimerFuture.Task.OrTimeout();
        Assert.True(periodicTimer.Cancel());
        Assert.True(periodicTimer.Completion.IsCanceled);
    }

    [Fact]
    public async Task TestQuiesce()
    {
        var timerRunFuture = new TaskCompletionSource();
        using var timerWaitLatch = new ManualResetEventSlim();
        IScheduledFuture timer = _processingTimeService.RegisterTimer(
            0,
            _ =>
            {
                timerRunFuture.SetResult();
                timerWaitLatch.WaitOrTimeout();
            });

        // wait for the timer to run, then quiesce the time service
        await timerRunFuture.Task.OrTimeout();
        Task quiesceCompletedFuture = _processingTimeService.Quiesce();

        // after the timer server is quiesced, tests RegisterTimer() and ScheduleAtFixedRate()
        Assert.IsType<NeverCompleteFuture>(_processingTimeService.RegisterTimer(0, _ => { }));
        Assert.IsType<NeverCompleteFuture>(
            _processingTimeService.ScheduleAtFixedRate(_ => { }, 0, long.MaxValue));
        Assert.IsType<NeverCompleteFuture>(
            _processingTimeService.ScheduleWithFixedDelay(_ => { }, 0, long.MaxValue));

        // when the timer is finished, the quiesce-completed future should be completed
        Assert.False(quiesceCompletedFuture.IsCompleted);
        timerWaitLatch.Set();
        await timer.Completion.OrTimeout();
        await quiesceCompletedFuture.OrTimeout();
    }

    /// <summary>Not in Java: timers that ran before don't matter, all running timers do.</summary>
    [Fact]
    public async Task TestQuiesceWaitsForAllRunningTimers()
    {
        var timers = new TestProcessingTimeService();
        IProcessingTimeService service = new ProcessingTimeServiceImpl(timers, callback => callback);
        service.RegisterTimer(1, _ => { });
        timers.SetCurrentTime(1);

        // two timers that run at the same time
        using var firstLatch = new ManualResetEventSlim();
        using var secondLatch = new ManualResetEventSlim();
        Task firstTimer = await StartTimer(2, firstLatch);
        Task secondTimer = await StartTimer(3, secondLatch);
        Task quiesceCompletedFuture = service.Quiesce();
        Assert.False(quiesceCompletedFuture.IsCompleted);

        firstLatch.Set();
        await firstTimer.OrTimeout();
        Assert.False(quiesceCompletedFuture.IsCompleted);

        secondLatch.Set();
        await secondTimer.OrTimeout();
        await quiesceCompletedFuture.OrTimeout();

        async Task<Task> StartTimer(long time, ManualResetEventSlim latch)
        {
            var isRunning = new TaskCompletionSource();
            service.RegisterTimer(
                time,
                _ =>
                {
                    isRunning.SetResult();
                    latch.WaitOrTimeout();
                });
            Task timer = Task.Run(() => timers.SetCurrentTime(time));
            await isRunning.Task.OrTimeout();
            return timer;
        }
    }

    [Fact]
    public void TestQuiesceWhenNoRunningTimers() =>
        Assert.True(_processingTimeService.Quiesce().IsCompletedSuccessfully);

    /// <summary>Not in Java: timers that have been registered before do not call their callbacks any more,
    /// but those of other operators do.</summary>
    [Fact]
    public async Task QuiescingOnlyAffectsTheTimersOfTheOperator()
    {
        IProcessingTimeService otherService =
            new ProcessingTimeServiceImpl(_timerService, callback => callback);
        using var blockTimers = new ManualResetEventSlim();
        ((IBaseProcessingTimeService)_timerService).RegisterTimer(0, _ => blockTimers.WaitOrTimeout());
        bool isFired = false;
        bool isOtherFired = false;
        IScheduledFuture timer = _processingTimeService.RegisterTimer(0, _ => isFired = true);
        IScheduledFuture otherTimer = otherService.RegisterTimer(0, _ => isOtherFired = true);

        Assert.True(_processingTimeService.Quiesce().IsCompleted);
        blockTimers.Set();
        await timer.Completion.OrTimeout();
        await otherTimer.Completion.OrTimeout();

        Assert.False(isFired);
        Assert.True(isOtherFired);
    }

    /// <summary>Not in Java: the callback can be executed by someone else, for example by the
    /// mailbox.</summary>
    [Fact]
    public async Task TheCallbackIsWrapped()
    {
        var times = new List<long>();
        IProcessingTimeService service = new ProcessingTimeServiceImpl(
            _timerService, callback => new Callback(time => callback.OnProcessingTime(time + 1)));

        await service.RegisterTimer(5, times.Add).Completion.OrTimeout();

        Assert.Equal([6L], times);
    }

    private sealed class Callback(Action<long> action) : IBaseProcessingTimeService.IProcessingTimeCallback
    {
        public void OnProcessingTime(long time) => action(time);
    }
}
