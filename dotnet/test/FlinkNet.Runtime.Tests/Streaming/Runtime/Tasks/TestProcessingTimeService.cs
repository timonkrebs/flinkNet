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
using FlinkNet.Util.Clocks;
using FlinkNet.Util.Concurrent;
using IProcessingTimeCallback = FlinkNet.Api.Common.Operators.IProcessingTimeService.IProcessingTimeCallback;

namespace FlinkNet.Tests.Streaming.Runtime.Tasks;

/// <summary>This is a <see cref="ITimerService"/> and <see cref="IProcessingTimeService"/> used <b>strictly
/// for testing</b> the processing time functionality.</summary>
public sealed class TestProcessingTimeService : ITimerService
{
    /// <summary>sorts the timers by timestamp so that they are processed in the correct order.</summary>
    private readonly PriorityQueue<CallbackTask, (long Timestamp, long Number)> _priorityQueue = new();

    private readonly ManualMsClock _clock = new(long.MinValue);

    private long _nextNumber;

    private volatile bool _isQuiesced;

    private volatile bool _isTerminated;

    public Clock Clock => _clock;

    public bool IsTerminated => _isTerminated;

    public long GetCurrentProcessingTime() => _clock.AbsoluteTimeMillis();

    public void Advance(long delta)
    {
        _clock.AdvanceTime(delta);
        MaybeFireTimers();
    }

    public void SetCurrentTime(long timestamp)
    {
        _clock.SetCurrentTime(timestamp);
        MaybeFireTimers();
    }

    private void MaybeFireTimers()
    {
        while (!_isQuiesced
            && _priorityQueue.TryPeek(
                out CallbackTask? callbackTask, out (long Timestamp, long Number) priority)
            && GetCurrentProcessingTime() >= priority.Timestamp)
        {
            _priorityQueue.Dequeue();
            if (callbackTask.IsDone)
            {
                continue;
            }
            callbackTask.OnProcessingTime(priority.Timestamp);
            if (callbackTask.Period is { } period)
            {
                Enqueue(callbackTask, priority.Timestamp + period);
            }
        }
    }

    public IScheduledFuture RegisterTimer(long timestamp, IProcessingTimeCallback target) =>
        Register(timestamp, new CallbackTask(target, null));

    public IScheduledFuture ScheduleAtFixedRate(
        IProcessingTimeCallback callback, long initialDelay, long period)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(period);
        return Register(GetCurrentProcessingTime() + initialDelay, new CallbackTask(callback, period));
    }

    /// <summary>for all testing purposed, there is no difference between the fixed rate and fixed
    /// delay</summary>
    public IScheduledFuture ScheduleWithFixedDelay(
        IProcessingTimeCallback callback, long initialDelay, long period) =>
        ScheduleAtFixedRate(callback, initialDelay, period);

    private CallbackTask Register(long timestamp, CallbackTask callbackTask)
    {
        if (_isTerminated)
        {
            throw new InvalidOperationException("terminated");
        }
        if (!_isQuiesced)
        {
            Enqueue(callbackTask, timestamp);
        }
        return callbackTask;
    }

    private void Enqueue(CallbackTask callbackTask, long timestamp) =>
        _priorityQueue.Enqueue(callbackTask, (timestamp, _nextNumber++));

    public Task Quiesce()
    {
        if (!_isTerminated)
        {
            _isQuiesced = true;
            _priorityQueue.Clear();
        }
        return Task.CompletedTask;
    }

    public void ShutdownService() => _isTerminated = true;

    public bool ShutdownServiceUninterruptible(long timeoutMs)
    {
        ShutdownService();
        return true;
    }

    public int NumActiveTimers => _priorityQueue.UnorderedItems.Count(entry => !entry.Element.IsDone);

    public IReadOnlySet<long> ActiveTimerTimestamps =>
        _priorityQueue.UnorderedItems
            .Where(entry => !entry.Element.IsDone)
            .Select(entry => entry.Priority.Timestamp)
            .ToHashSet();

    // ------------------------------------------------------------------------

    private sealed class CallbackTask(IProcessingTimeCallback callback, long? period) : IScheduledFuture
    {
        private readonly TaskCompletionSource _completion =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public long? Period => period;

        public Task Completion => _completion.Task;

        public bool IsDone => Completion.IsCompleted;

        public void OnProcessingTime(long timestamp)
        {
            callback.OnProcessingTime(timestamp);
            if (period is null)
            {
                _completion.TrySetResult();
            }
        }

        public bool Cancel() => _completion.TrySetCanceled();
    }

    /// <summary>Similar to <see cref="ManualClock"/>, but with ms precision and thus greater range. This is
    /// needed to support registering and firing timers with <see cref="long.MaxValue"/>.</summary>
    private sealed class ManualMsClock(long startTime) : Clock
    {
        private long _currentTime = startTime;

        public override long AbsoluteTimeMillis() => Interlocked.Read(ref _currentTime);

        public override long RelativeTimeMillis() => Interlocked.Read(ref _currentTime);

        public override long RelativeTimeNanos() => Interlocked.Read(ref _currentTime) * 1_000_000;

        /// <summary>Advances the time by the given milliseconds. Time can also move backwards by supplying a
        /// negative value. This method performs no overflow check.</summary>
        public void AdvanceTime(long milliseconds) => Interlocked.Add(ref _currentTime, milliseconds);

        /// <summary>Sets the time to the given value.</summary>
        public void SetCurrentTime(long time) => Interlocked.Exchange(ref _currentTime, time);
    }
}
