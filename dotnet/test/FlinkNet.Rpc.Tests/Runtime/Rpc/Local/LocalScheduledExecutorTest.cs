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
using FlinkNet.Runtime.Rpc;
using FlinkNet.Runtime.Rpc.Local;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Tests.TestUtils.Logging;
using FlinkNet.Util.Concurrent;
using Microsoft.Extensions.Logging;
using Xunit;

namespace FlinkNet.Tests.Runtime.Rpc.Local;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>Tests for the <see cref="LocalScheduledExecutor"/>.</summary>
public class LocalScheduledExecutorTest(RpcServiceFixture fixture) : IClassFixture<RpcServiceFixture>
{
    private static readonly TimeSpan Millisecond = TimeSpan.FromMilliseconds(1);

    private readonly IScheduledExecutor _executor = fixture.RpcService.ScheduledExecutor;

    [Fact]
    public async Task ActionsRunInTheThreadsOfTheService()
    {
        string? name = await _executor.Schedule(() => Thread.CurrentThread.Name, TimeSpan.Zero)
            .Completion.OrTimeout();

        Assert.Matches("^flink-rpc-[0-9]+$", name);
    }

    [Fact]
    public async Task TheExceptionOfAScheduledActionEndsUpInItsFuture()
    {
        var error = new InvalidOperationException("failed");

        IScheduledFuture action = _executor.Schedule(() => throw error, Millisecond);
        IScheduledFuture<int> function = _executor.Schedule<int>(() => throw error, Millisecond);

        foreach (Task completion in new[] { action.Completion, function.Completion })
        {
            Assert.Same(
                error,
                await Assert.ThrowsAsync<InvalidOperationException>(() => completion.OrTimeout()));
        }
        Assert.False(action.Cancel());
    }

    [Fact]
    public async Task TheExceptionOfAnExecutedActionIsLogged()
    {
        using var loggerAuditing = new LoggerAuditing(typeof(RpcDispatcher), LogLevel.Error);
        var error = new InvalidOperationException("failed");
        var done = new TaskCompletionSource();

        _executor.Execute(
            () =>
            {
                done.SetResult();
                throw error;
            });
        await done.Task.OrTimeout();

        for (int i = 0; loggerAuditing.Events.All(logEvent => logEvent.Exception != error); i++)
        {
            Assert.True(i < 1000, "The exception has not been logged.");
            await Task.Delay(1);
        }
        Assert.StartsWith(
            "Caught exception while executing ",
            Assert.Single(loggerAuditing.Events, logEvent => logEvent.Exception == error).Message);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task APeriodicActionEndsWithAnException(bool isFixedRate)
    {
        int runs = 0;
        var error = new InvalidOperationException("third run");

        IScheduledFuture future = Schedule(
            isFixedRate,
            () =>
            {
                if (++runs == 3)
                {
                    throw error;
                }
            });

        Assert.Same(
            error, await Assert.ThrowsAsync<InvalidOperationException>(() => future.Completion.OrTimeout()));
        await Task.Delay(10);
        Assert.Equal(3, runs);
        Assert.False(future.Cancel());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task APeriodicActionCanCancelItself(bool isFixedRate)
    {
        int runs = 0;
        var started = new TaskCompletionSource<IScheduledFuture>();

        started.SetResult(
            Schedule(
                isFixedRate,
                () =>
                {
                    if (++runs == 3)
                    {
                        started.Task.Result.Cancel();
                    }
                }));

        await Assert.ThrowsAsync<TaskCanceledException>(() => started.Task.Result.Completion.OrTimeout());
        await Task.Delay(10);
        Assert.Equal(3, runs);
    }

    /// <summary>With a fixed rate, the runs that are late are made up for. With a fixed delay, there is
    /// always time between two runs.</summary>
    [Fact]
    public async Task ARateIsMeasuredFromStartToStartAndADelayFromEndToStart()
    {
        var period = TimeSpan.FromMilliseconds(20);
        List<TimeSpan> starts;
        int attempts = 0;
        do
        {
            starts = await Record(_executor.ScheduleAtFixedRate).OrTimeout();
            Assert.All(starts.Select((time, i) => (time, i)), run => Assert.True(run.time >= run.i * period));
            Assert.True(++attempts < 100, "The late runs have never been made up for.");
        }
        while (starts[3] - starts[1] >= 2 * period); // the machine was busy with something else

        starts = await Record(_executor.ScheduleWithFixedDelay).OrTimeout();
        Assert.True(starts[1] - starts[0] >= 4 * period);
        Assert.True(starts[2] - starts[1] >= period);
        Assert.True(starts[3] - starts[2] >= period);

        // The first run takes until the fourth is due
        async Task<List<TimeSpan>> Record(Func<Action, TimeSpan, TimeSpan, IScheduledFuture> schedule)
        {
            long start = Stopwatch.GetTimestamp();
            var starts = new List<TimeSpan>();
            var done = new TaskCompletionSource();
            IScheduledFuture future = schedule(
                () =>
                {
                    starts.Add(Stopwatch.GetElapsedTime(start));
                    if (starts.Count == 1)
                    {
                        Thread.Sleep(3 * period);
                    }
                    else if (starts.Count == 4)
                    {
                        done.SetResult();
                    }
                },
                TimeSpan.Zero,
                period);
            await done.Task;
            future.Cancel();
            return starts.Take(4).ToList();
        }
    }

    /// <summary>They would only be due much later.</summary>
    [Fact]
    public async Task CancelledActionsDoNotNeedMemoryAnyMore()
    {
        List<WeakReference> cancelled = ScheduleAndCancel();
        ScheduleAndCancel();

        for (int i = 0; i < 100 && cancelled.Count(reference => reference.IsAlive) > 300; i++)
        {
            await Task.Delay(10);
            GC.Collect();
        }

        Assert.InRange(cancelled.Count(reference => reference.IsAlive), 0, 300);

        List<WeakReference> ScheduleAndCancel() =>
            Enumerable.Range(0, 1000).Select(
                _ =>
                {
                    IScheduledFuture future = _executor.Schedule(() => { }, TimeSpan.FromDays(1));
                    Assert.True(future.Cancel());
                    return new WeakReference(future);
                }).ToList();
    }

    /// <summary>In Java, whoever waits for them waits forever.</summary>
    [Fact]
    public async Task ClosingTheServiceCancelsWhatIsScheduled()
    {
        IRpcService rpcService =
            IRpcSystem.Load().LocalServiceBuilder(new Configuration()).CreateAndStart();
        IScheduledExecutor executor = rpcService.ScheduledExecutor;
        var hour = TimeSpan.FromHours(1);
        var isExecuted = new TaskCompletionSource();
        List<IScheduledFuture> futures =
        [
            executor.Schedule(() => { }, hour), executor.Schedule(() => 1, hour),
            executor.ScheduleAtFixedRate(() => { }, TimeSpan.Zero, Millisecond),
            executor.ScheduleWithFixedDelay(() => { }, TimeSpan.Zero, Millisecond),
        ];

        await rpcService.CloseAsync().OrTimeout();
        futures.Add(executor.Schedule(() => { }, TimeSpan.Zero));
        futures.Add(executor.Schedule(() => 1, TimeSpan.Zero));
        futures.Add(executor.ScheduleAtFixedRate(() => { }, TimeSpan.Zero, Millisecond));
        futures.Add(executor.ScheduleWithFixedDelay(() => { }, TimeSpan.Zero, Millisecond));

        foreach (IScheduledFuture future in futures)
        {
            await Assert.ThrowsAsync<TaskCanceledException>(() => future.Completion.OrTimeout());
        }

        // As in Java, this still works
        executor.Execute(isExecuted.SetResult);
        await isExecuted.Task.OrTimeout();
    }

    [Fact]
    public void ArgumentsAreChecked()
    {
        Assert.Throws<ArgumentNullException>(() => _executor.Execute(null!));
        Assert.Throws<ArgumentNullException>(() => _executor.Schedule(null!, Millisecond));
        Assert.Throws<ArgumentNullException>(() => _executor.Schedule<int>(null!, Millisecond));
        foreach (bool isFixedRate in new[] { false, true })
        {
            Assert.Throws<ArgumentNullException>(() => Schedule(isFixedRate, null!));
            Assert.Throws<ArgumentOutOfRangeException>(() => Schedule(isFixedRate, () => { }, TimeSpan.Zero));
            Assert.Throws<ArgumentOutOfRangeException>(() => Schedule(isFixedRate, () => { }, -Millisecond));
        }
    }

    private IScheduledFuture Schedule(bool isFixedRate, Action command, TimeSpan? period = null) =>
        isFixedRate
            ? _executor.ScheduleAtFixedRate(command, TimeSpan.Zero, period ?? Millisecond)
            : _executor.ScheduleWithFixedDelay(command, TimeSpan.Zero, period ?? Millisecond);
}
