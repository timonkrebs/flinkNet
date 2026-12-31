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
using FlinkNet.Runtime.Concurrent;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Tests.TestUtils.Logging;
using Microsoft.Extensions.Logging;
using Xunit;

namespace FlinkNet.Tests.Runtime.Concurrent;

/// <summary>Tests for the <see cref="TimerThread"/>.</summary>
public sealed class TimerThreadTest : IDisposable
{
    private readonly TimerThread _timer = new("test-timer");
    private readonly List<int> _log = [];
    private readonly TaskCompletionSource _done = new();
    private readonly ManualResetEventSlim _unblock = new();

    public void Dispose()
    {
        _unblock.Set();
        _timer.Dispose();
    }

    [Fact]
    public async Task EntriesAreCalledInTheOrderOfTheirDueTimes()
    {
        long start = TimerThread.GetDueTime(TimeSpan.Zero);
        BlockTimer();
        foreach (int number in new[] { 3, 1, 4, 2, 0 })
        {
            _timer.TryAdd(new Entry(() => _log.Add(number)), start + number + 1);
        }
        _timer.TryAdd(new Entry(_done.SetResult), start + 10);
        _unblock.Set();
        await _done.Task.OrTimeout();

        Assert.Equal([0, 1, 2, 3, 4], _log);
    }

    [Fact]
    public async Task TheThreadWaitsForANewEntryThatIsDueEarlier()
    {
        _timer.TryAdd(new Entry(() => _log.Add(1)), TimeSpan.MaxValue);
        await Task.Delay(10);
        Add(0, 5);
        AddLast(5);
        await _done.Task.OrTimeout();

        Assert.Equal([0], _log);
    }

    [Fact]
    public async Task EntriesWithTheSameDueTimeAreCalledInTheOrderInWhichTheyWereAdded()
    {
        long dueTime = TimerThread.GetDueTime(TimeSpan.FromMilliseconds(10));
        for (int i = 0; i < 100; i++)
        {
            int number = i;
            _timer.TryAdd(new Entry(() => _log.Add(number)), dueTime);
        }
        _timer.TryAdd(new Entry(_done.SetResult), dueTime);
        await _done.Task.OrTimeout();

        Assert.Equal(Enumerable.Range(0, 100), _log);
    }

    [Fact]
    public async Task AnEntryIsNeverCalledTooEarly()
    {
        var early = new List<long>();
        const int entries = 200;
        int called = 0;
        for (int i = 0; i < entries; i++)
        {
            long dueTime = TimerThread.GetDueTime(TimeSpan.FromTicks(i * 777));
            _timer.TryAdd(
                new Entry(
                    () =>
                    {
                        if (Stopwatch.GetTimestamp() < dueTime)
                        {
                            early.Add(dueTime);
                        }
                        if (++called == entries)
                        {
                            _done.SetResult();
                        }
                    }),
                dueTime);
        }
        await _done.Task.OrTimeout();

        Assert.Empty(early);
    }

    [Fact]
    public void ADueTimeIsRoundedUp()
    {
        Assert.Equal(100, TimerThread.Add(100, TimeSpan.Zero));
        Assert.Equal(100, TimerThread.Add(100, TimeSpan.FromSeconds(-1)));
        Assert.Equal(100 + Stopwatch.Frequency, TimerThread.Add(100, TimeSpan.FromSeconds(1)));
        for (int ticks = 1; ticks < 1000; ticks++)
        {
            long dueTime = TimerThread.Add(0, TimeSpan.FromTicks(ticks));
            Assert.InRange((double)dueTime / Stopwatch.Frequency, TimeSpan.FromTicks(ticks).TotalSeconds, 1);
        }

        // There is no overflow
        Assert.InRange(TimerThread.GetDueTime(TimeSpan.MaxValue), long.MaxValue / 2, long.MaxValue);
    }

    [Fact]
    public async Task ARemovedEntryIsNotCalled()
    {
        BlockTimer();
        var entry = new Entry(() => _log.Add(1));
        Assert.True(_timer.TryAdd(entry, TimeSpan.Zero));
        AddLast(0);

        Assert.True(entry.TryRemoveEntry());
        Assert.False(entry.TryRemoveEntry());
        _unblock.Set();
        await _done.Task.OrTimeout();

        Assert.Empty(_log);
        Assert.False(entry.IsClosed);
        Assert.Equal(0, _timer.Count);
    }

    [Fact]
    public async Task AnEntryThatHasBeenCalledCannotBeRemoved()
    {
        var entry = new Entry(_done.SetResult);
        _timer.TryAdd(entry, TimeSpan.Zero);
        await _done.Task.OrTimeout();

        Assert.False(entry.TryRemoveEntry());
    }

    [Fact]
    public async Task ManyRemovedEntriesDoNotKeepTheirMemory()
    {
        BlockTimer();
        for (int i = 0; i < 300; i++)
        {
            Add(i, 0);
        }
        AddLast(0);

        // These are due so late that nothing but the clean-up releases them
        List<WeakReference> removed = AddAndRemove();
        AddAndRemove();
        _unblock.Set();
        await _done.Task.OrTimeout();

        for (int i = 0; i < 10 && removed.Exists(reference => reference.IsAlive); i++)
        {
            GC.Collect();
            await Task.Delay(10);
        }
        Assert.InRange(removed.Count(reference => reference.IsAlive), 0, 150);
        Assert.Equal(Enumerable.Range(0, 300), _log);
        Assert.Equal(0, _timer.Count);

        List<WeakReference> AddAndRemove() =>
            Enumerable.Range(0, 1000).Select(
                _ =>
                {
                    var entry = new Entry(() => { });
                    _timer.TryAdd(entry, TimeSpan.FromDays(1));
                    entry.TryRemoveEntry();
                    return new WeakReference(entry);
                }).ToList();
    }

    [Fact]
    public async Task AnExceptionDoesNotStopTheThread()
    {
        using var loggerAuditing = new LoggerAuditing(typeof(TimerThread), LogLevel.Error);
        var error = new InvalidOperationException("faulty entry");

        _timer.TryAdd(new Entry(() => throw error), TimeSpan.Zero);
        AddLast(0);
        await _done.Task.OrTimeout();

        LogEvent logEvent = Assert.Single(loggerAuditing.Events, logEvent => logEvent.Exception == error);
        Assert.Equal("Caught exception while executing a timer.", logEvent.Message);
    }

    [Fact]
    public async Task ClosingTellsTheRemainingEntries()
    {
        BlockTimer();
        var entries = Enumerable.Range(0, 3).Select(_ => new Entry(() => _log.Add(0))).ToArray();
        foreach (Entry entry in entries)
        {
            _timer.TryAdd(entry, TimeSpan.Zero);
        }
        entries[1].TryRemoveEntry();
        Assert.False(_timer.IsClosed);

        _timer.Dispose();
        _timer.Dispose();

        Assert.True(_timer.IsClosed);
        Assert.Equal([true, false, true], entries.Select(entry => entry.IsClosed));
        var late = new Entry(() => _log.Add(0));
        Assert.False(_timer.TryAdd(late, TimeSpan.Zero));
        _unblock.Set();
        await Task.Delay(20);
        Assert.Empty(_log);
        Assert.False(late.IsClosed);
    }

    [Fact]
    public async Task TheThreadBelongsToTheTimer()
    {
        var local = new AsyncLocal<string> { Value = "of the creator" };
        string? value = "?";
        var thread = new TaskCompletionSource<Thread>();
        _timer.TryAdd(
            new Entry(
                () =>
                {
                    value = local.Value;
                    thread.SetResult(Thread.CurrentThread);
                }),
            TimeSpan.Zero);
        Thread timerThread = await thread.Task.OrTimeout();

        Assert.Null(value);
        Assert.Equal("test-timer", timerThread.Name);
        Assert.True(timerThread.IsBackground);

        _timer.Dispose();
        Assert.True(timerThread.Join(TimeSpan.FromSeconds(60)));
    }

    [Fact]
    public async Task TheNumberOfWaitingEntriesIsKnown()
    {
        Assert.Equal(0, _timer.Count);
        var entries = Enumerable.Range(0, 3).Select(_ => new Entry(() => { })).ToArray();
        foreach (Entry entry in entries)
        {
            _timer.TryAdd(entry, TimeSpan.FromDays(1));
        }
        Assert.Equal(3, _timer.Count);

        entries[1].TryRemoveEntry();
        Assert.Equal(2, _timer.Count);
        AddLast(0);
        await _done.Task.OrTimeout();
        Assert.Equal(2, _timer.Count);

        _timer.Dispose();
        Assert.Equal(0, _timer.Count);
    }

    [Fact]
    public async Task CompletionWaitsForTheEntryThatIsBeingCalled()
    {
        var called = new TaskCompletionSource();
        bool isLeft = false;
        _timer.TryAdd(
            new Entry(
                () =>
                {
                    called.SetResult();
                    _unblock.WaitOrTimeout();
                    Volatile.Write(ref isLeft, true);
                }),
            TimeSpan.Zero);
        await called.Task.OrTimeout();

        _timer.Dispose();
        Assert.False(_timer.Completion.IsCompleted);
        Assert.False(_timer.Join(TimeSpan.FromMilliseconds(10)));

        _unblock.Set();
        await _timer.Completion.OrTimeout();
        Assert.True(Volatile.Read(ref isLeft));
        Assert.True(_timer.Join(TimeSpan.FromSeconds(60)));
    }

    [Fact]
    public void ATimerWithoutEntriesHasNoThread()
    {
        Assert.True(_timer.Join(TimeSpan.Zero));
        Assert.False(_timer.Completion.IsCompleted);

        _timer.Dispose();

        Assert.True(_timer.Completion.IsCompletedSuccessfully);
    }

    [Fact]
    public async Task DisposeAndInterruptInterruptsTheEntryThatIsBeingCalled()
    {
        var called = new TaskCompletionSource();
        var interrupted = new TaskCompletionSource<ThreadInterruptedException>();
        _timer.TryAdd(
            new Entry(
                () =>
                {
                    called.SetResult();
                    try
                    {
                        Thread.Sleep(TimeSpan.FromSeconds(60));
                    }
                    catch (ThreadInterruptedException e)
                    {
                        interrupted.SetResult(e);
                    }
                }),
            TimeSpan.Zero);
        await called.Task.OrTimeout();

        _timer.DisposeAndInterrupt();

        await interrupted.Task.OrTimeout();
        await _timer.Completion.OrTimeout();
    }

    /// <summary>An entry that does not wait for anything any more does not notice the interruption. The
    /// thread must end nevertheless.</summary>
    [Fact]
    public async Task ALateInterruptionDoesNotKeepTheThreadFromEnding()
    {
        for (int i = 0; i < 300; i++)
        {
            var timer = new TimerThread("test-timer-" + i);
            var called = new TaskCompletionSource();
            timer.TryAdd(new Entry(called.SetResult), TimeSpan.Zero);
            timer.TryAdd(new Entry(() => { }), TimeSpan.FromDays(1));
            if (i % 2 == 0)
            {
                await called.Task.OrTimeout();
            }

            timer.DisposeAndInterrupt();

            await timer.Completion.OrTimeout();
            Assert.True(timer.Join(TimeSpan.FromSeconds(60)));
        }
    }

    /// <summary>The timer does not call any further entries until <see cref="_unblock"/> is set.</summary>
    private void BlockTimer() => _timer.TryAdd(new Entry(_unblock.WaitOrTimeout), 0);

    private void Add(int number, int milliseconds) =>
        _timer.TryAdd(new Entry(() => _log.Add(number)), TimeSpan.FromMilliseconds(milliseconds));

    private void AddLast(int milliseconds) =>
        _timer.TryAdd(new Entry(_done.SetResult), TimeSpan.FromMilliseconds(milliseconds));

    private sealed class Entry(Action onDue) : TimerThread.Entry
    {
        public bool IsClosed { get; private set; }

        public bool TryRemoveEntry() => TryRemove();

        protected internal override void OnDue() => onDue();

        protected internal override void OnClosed() => IsClosed = true;
    }
}
