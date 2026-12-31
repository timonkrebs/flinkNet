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

using System.Diagnostics;
using System.Runtime.CompilerServices;
using FlinkNet.Streaming.Runtime.Tasks;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Util.Concurrent;
using Xunit;

namespace FlinkNet.Tests.Streaming.Runtime.Tasks;

/// <summary>Tests for <see cref="SystemProcessingTimeService"/>.</summary>
public sealed class SystemProcessingTimeServiceTest : IDisposable
{
    private readonly TaskCompletionSource<Exception> _error =
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    private readonly SystemProcessingTimeService _service;

    /// <summary>As an interface, so that it can be used with lambda expressions.</summary>
    private readonly IProcessingTimeService _timer;

    public SystemProcessingTimeServiceTest()
    {
        _service = new SystemProcessingTimeService(e => _error.TrySetResult(e));
        _timer = _service;
    }

    public void Dispose() => _service.ShutdownService();

    /// <summary>Tests that ScheduleAtFixedRate is actually triggered multiple times with the expected
    /// scheduled timestamps.</summary>
    [Fact]
    public async Task TestScheduleAtFixedRate()
    {
        const long initialDelay = 10L;
        const long period = 10L;
        var timestamps = new List<long>();
        var done = new TaskCompletionSource();

        long before = _timer.GetCurrentProcessingTime();
        _timer.ScheduleAtFixedRate(
            timestamp =>
            {
                timestamps.Add(timestamp);
                Thread.Sleep(10);
                if (timestamps.Count == 3)
                {
                    done.SetResult();
                }
            },
            initialDelay,
            period);
        long after = _timer.GetCurrentProcessingTime();
        await done.Task.OrTimeout();
        await _timer.Quiesce().OrTimeout();

        // The time that an execution takes doesn't matter.
        Assert.InRange(timestamps[0], before + initialDelay, after + initialDelay);
        Assert.Equal([0L, period, 2 * period], timestamps.Take(3).Select(time => time - timestamps[0]));
        Assert.False(_error.Task.IsCompleted);
    }

    /// <summary>Tests that ScheduleWithFixedDelay is actually triggered multiple times with the expected
    /// scheduled timestamps.</summary>
    [Fact]
    public async Task TestScheduleAtFixedDelay()
    {
        const long initialDelay = 10L;
        const long period = 10L;
        const long executionDelay = 10L;
        var timestamps = new List<long>();
        var executionTimes = new List<long>();
        var pauses = new List<TimeSpan>();
        long lastEnd = 0;
        var done = new TaskCompletionSource();

        long before = _timer.GetCurrentProcessingTime();
        _timer.ScheduleWithFixedDelay(
            timestamp =>
            {
                pauses.Add(Stopwatch.GetElapsedTime(lastEnd));
                timestamps.Add(timestamp);
                Thread.Sleep((int)executionDelay);
                executionTimes.Add(_timer.GetCurrentProcessingTime());
                lastEnd = Stopwatch.GetTimestamp();
                if (timestamps.Count == 3)
                {
                    done.SetResult();
                }
            },
            initialDelay,
            period);
        long after = _timer.GetCurrentProcessingTime();
        await done.Task.OrTimeout();
        await _timer.Quiesce().OrTimeout();

        // The next execution depends on the end of the last one.
        Assert.InRange(timestamps[0], before + initialDelay, after + initialDelay);
        for (int i = 1; i < timestamps.Count; i++)
        {
            Assert.InRange(timestamps[i], executionTimes[i - 1] + period, long.MaxValue);
            Assert.InRange(pauses[i], TimeSpan.FromMilliseconds(period), TimeSpan.MaxValue);
        }
        Assert.False(_error.Task.IsCompleted);
    }

    /// <summary>Tests that shutting down the <see cref="SystemProcessingTimeService"/> will also cancel the
    /// scheduled at fix rate future.</summary>
    [Fact]
    public async Task TestQuiesceAndAwaitingCancelsScheduledAtFixRateFuture()
    {
        IScheduledFuture scheduledFuture = _timer.ScheduleAtFixedRate(_ => { }, 0L, 10L);
        Assert.False(scheduledFuture.Completion.IsCompleted);

        // this should cancel our future
        await _timer.Quiesce().OrTimeout();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => scheduledFuture.Completion.OrTimeout());

        scheduledFuture = _timer.ScheduleAtFixedRate(_ => throw new Exception("Test exception."), 0L, 100L);

        Assert.IsType<NeverCompleteFuture>(scheduledFuture);
        Assert.Equal(0, _service.NumTasksScheduled);
        Assert.False(_error.Task.IsCompleted);
    }

    [Fact]
    public async Task TestImmediateShutdown()
    {
        Assert.False(_service.IsTerminated);
        var latch = new TaskCompletionSource();

        // the task should trigger immediately and sleep until terminated with interruption
        _timer.RegisterTimer(
            _timer.GetCurrentProcessingTime(),
            _ =>
            {
                latch.SetResult();
                Thread.Sleep(100000000);
            });
        await latch.Task.OrTimeout();
        _service.ShutdownService();

        Assert.True(_service.IsTerminated);
        Assert.Equal(0, _service.NumTasksScheduled);
        Assert.Throws<InvalidOperationException>(() =>
            _timer.RegisterTimer(_timer.GetCurrentProcessingTime() + 1000, _ => { }));
        Assert.Throws<InvalidOperationException>(() => _timer.ScheduleAtFixedRate(_ => { }, 0L, 100L));

        // check that the task eventually responded to interruption
        Assert.IsType<ThreadInterruptedException>(await _error.Task.OrTimeout());
        await _timer.Quiesce().OrTimeout();
        Assert.True(_service.IsTerminated);
    }

    [Fact]
    public async Task TestQuiescing()
    {
        var latch = new TaskCompletionSource();
        bool isLeft = false;
        IScheduledFuture running = _timer.RegisterTimer(
            _timer.GetCurrentProcessingTime() + 20L,
            _ =>
            {
                latch.SetResult();
                // delay a bit before leaving the method
                Thread.Sleep(5);
                Volatile.Write(ref isLeft, true);
            });

        // after the task triggered, shut the timer down cleanly, waiting for the task to finish
        await latch.Task.OrTimeout();
        Assert.True(_service.IsAlive);
        await _timer.Quiesce().OrTimeout();
        Assert.False(_service.IsAlive);
        Assert.False(_service.IsTerminated);
        Assert.True(Volatile.Read(ref isLeft));
        Assert.True(running.Completion.IsCompletedSuccessfully);

        // should be able to schedule more tasks (that never get executed)
        IScheduledFuture future =
            _timer.RegisterTimer(_timer.GetCurrentProcessingTime() - 5L, _ => throw new Exception("test"));
        Assert.IsType<NeverCompleteFuture>(future);

        // nothing should be scheduled right now
        Assert.Equal(0, _service.NumTasksScheduled);

        // check that no asynchronous error was reported - that ensures that the newly scheduled
        // triggerable did, in fact, not trigger
        Assert.False(_error.Task.IsCompleted);
    }

    [Fact]
    public void TestFutureCancellation()
    {
        Assert.Equal(0, _service.NumTasksScheduled);

        // schedule something
        IScheduledFuture future =
            _timer.RegisterTimer(_timer.GetCurrentProcessingTime() + 100000000, _ => { });
        Assert.Equal(1, _service.NumTasksScheduled);
        Assert.True(future.Cancel());
        Assert.Equal(0, _service.NumTasksScheduled);

        future = _timer.ScheduleAtFixedRate(_ => { }, 10000000000L, 50L);
        Assert.Equal(1, _service.NumTasksScheduled);
        Assert.True(future.Cancel());
        Assert.Equal(0, _service.NumTasksScheduled);

        // check that no asynchronous error was reported
        Assert.False(_error.Task.IsCompleted);
    }

    [Fact]
    public async Task TestShutdownAndWaitPending()
    {
        using var blockUntilTriggered = new ManualResetEventSlim();
        Task timerExecutionFinished = await BlockTimer(blockUntilTriggered);
        Assert.False(_service.IsTerminated);

        // Check that we wait for the timer to terminate. As the timer blocks on the second latch,
        // this should time out.
        Assert.False(_service.ShutdownAndAwaitPending(TimeSpan.FromMilliseconds(100)));

        // Let the timer proceed.
        blockUntilTriggered.Set();

        // Now we should succeed in terminating the timer.
        Assert.True(_service.ShutdownAndAwaitPending(TimeSpan.FromSeconds(60)));
        Assert.True(timerExecutionFinished.IsCompleted);
        Assert.True(_service.IsTerminated);
    }

    [Fact]
    public async Task TestShutdownServiceUninterruptible()
    {
        const long timeoutMs = 50L;
        using var blockUntilTriggered = new ManualResetEventSlim();
        Task timerFinished = await BlockTimer(blockUntilTriggered);
        Assert.False(_service.IsTerminated);

        bool isShutDown = true;
        bool isInterrupted = false;
        TimeSpan duration = TimeSpan.Zero;
        TestThread interruptTarget = TestThread.Start(() =>
        {
            // on a busy machine, the interruptions of the other thread could start too late
            Thread.CurrentThread.Interrupt();
            long startTime = Stopwatch.GetTimestamp();
            isShutDown = _service.ShutdownServiceUninterruptible(timeoutMs);
            duration = Stopwatch.GetElapsedTime(startTime);
            try
            {
                Thread.Sleep(0);
            }
            catch (ThreadInterruptedException)
            {
                isInterrupted = true;
            }
        });
        while (interruptTarget.IsAlive)
        {
            interruptTarget.Interrupt();
            Thread.Sleep(1);
        }
        interruptTarget.Sync();

        // check that termination did not succeed (because of blocking timer execution)
        Assert.False(isShutDown);
        Assert.True(isInterrupted);

        // check that termination flag was set.
        Assert.True(_service.IsTerminated);

        // check that the blocked timer is still in flight.
        Assert.False(timerFinished.IsCompleted);

        // check that we waited until timeout
        Assert.InRange(duration, TimeSpan.FromMilliseconds(timeoutMs), TimeSpan.MaxValue);

        blockUntilTriggered.Set();
        Assert.True(_service.ShutdownServiceUninterruptible(60_000));
        Assert.True(timerFinished.IsCompleted);

        // nobody has interrupted this thread
        Thread.Sleep(0);
    }

    /// <summary>Not in Java: a timer fires one millisecond after its timestamp, because records with this
    /// timestamp may still arrive until then.</summary>
    [Fact]
    public async Task ATimerIsNeverFiredTooEarly()
    {
        var early = new List<long>();
        long now = _timer.GetCurrentProcessingTime();
        Task[] timers = Enumerable.Range(-5, 40).Select(i => _timer.RegisterTimer(
            now + i,
            timestamp =>
            {
                if (_timer.GetCurrentProcessingTime() <= timestamp)
                {
                    early.Add(timestamp - now);
                }
            }).Completion).ToArray();
        await Task.WhenAll(timers).OrTimeout();

        Assert.Empty(early);
        Assert.Equal(0, ProcessingTimeServiceUtil.GetProcessingTimeDelay(4, 5));
        Assert.Equal(1, ProcessingTimeServiceUtil.GetProcessingTimeDelay(5, 5));
        Assert.Equal(3, ProcessingTimeServiceUtil.GetProcessingTimeDelay(7, 5));
    }

    /// <summary>Not in Java: the exception of a callback is reported, and a callback that is repeated goes
    /// on.</summary>
    [Fact]
    public async Task AnExceptionDoesNotStopTheService()
    {
        int calls = 0;
        var done = new TaskCompletionSource();
        IScheduledFuture future = _timer.ScheduleAtFixedRate(
            _ =>
            {
                if (++calls == 2)
                {
                    done.SetResult();
                }
                throw new IOException("test " + calls);
            },
            0,
            1);

        await done.Task.OrTimeout();
        Exception error = await _error.Task.OrTimeout();

        Assert.Equal("test 1", Assert.IsType<IOException>(error).Message);
        Assert.False(future.Completion.IsCompleted);
    }

    /// <summary>Not in Java: whoever waits for a timer learns that it will not fire any more.</summary>
    [Fact]
    public async Task ShuttingDownCancelsTheWaitingTimers()
    {
        IScheduledFuture timer = _timer.RegisterTimer(long.MaxValue, _ => { });

        _service.ShutdownService();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => timer.Completion.OrTimeout());
    }

    /// <summary>Not in Java.</summary>
    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    public void ThePeriodHasToBePositive(long period)
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => _timer.ScheduleAtFixedRate(_ => { }, 0, period));
        Assert.Throws<ArgumentOutOfRangeException>(() => _timer.ScheduleWithFixedDelay(_ => { }, 0, period));
    }

    /// <summary>Not in Java: if nobody uses a service any more, its thread ends, even if there are
    /// timers.</summary>
    [Fact]
    public async Task AForgottenServiceIsShutDown()
    {
        (WeakReference service, Task timer) = CreateForgottenService();
        for (int i = 0; i < 100 && !timer.IsCompleted; i++)
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
            await Task.Delay(10);
        }
        Assert.True(timer.IsCanceled);
        Assert.False(service.IsAlive);

        [MethodImpl(MethodImplOptions.NoInlining)]
        static (WeakReference Service, Task Timer) CreateForgottenService()
        {
            var service = new SystemProcessingTimeService(_ => { });
            IScheduledFuture timer = ((IProcessingTimeService)service).RegisterTimer(long.MaxValue, _ => { });
            return (new WeakReference(service), timer.Completion);
        }
    }

    /// <summary>Starts a repeated timer that ignores interruptions until the signal is set.</summary>
    /// <returns>A task that completes after the first execution</returns>
    private async Task<Task> BlockTimer(ManualResetEventSlim blockUntilTriggered)
    {
        var waitUntilTimerStarted = new TaskCompletionSource();
        var finished = new TaskCompletionSource();
        _timer.ScheduleAtFixedRate(
            _ =>
            {
                waitUntilTimerStarted.TrySetResult();
                bool unblocked = false;
                while (!unblocked)
                {
                    try
                    {
                        blockUntilTriggered.Wait();
                        unblocked = true;
                    }
                    catch (ThreadInterruptedException)
                    {
                    }
                }
                finished.TrySetResult();
            },
            0L,
            10L);
        await waitUntilTimerStarted.Task.OrTimeout();
        return finished.Task;
    }
}
