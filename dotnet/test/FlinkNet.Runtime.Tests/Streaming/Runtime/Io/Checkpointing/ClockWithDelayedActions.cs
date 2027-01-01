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

namespace FlinkNet.Tests.Streaming.Runtime.Io.Checkpointing;

/// <summary>A clock that the test advances, with timers that fire when their time has come.</summary>
public sealed class ClockWithDelayedActions : Clock
{
    // must start at least at 100 ms, because ValidatingCheckpointHandler
    // expects barriers to have positive timestamps
    private readonly ManualClock _clock = new(100_000_000);
    private readonly List<DelayedAction> _actions = [];

    /// <summary>Whether timers can be cancelled. If not, they fire anyway, as if they had been due just
    /// before they were cancelled.</summary>
    public bool CanCancel { get; init; } = true;

    /// <summary>The number of timers that have neither fired nor been cancelled.</summary>
    public int NumTimers => _actions.Count;

    /// <summary>The number of timers that should have been cancelled.</summary>
    public int NumCancelledTimers { get; private set; }

    /// <summary>A <c>BarrierAlignmentUtil.DelayableTimer</c>.</summary>
    public Action RegisterTask(Action task, TimeSpan delay)
    {
        var action = new DelayedAction(_clock.RelativeTimeNanos() + (delay.Ticks * 100), task);
        _actions.Add(action);
        return () =>
        {
            NumCancelledTimers++;
            if (CanCancel)
            {
                _actions.Remove(action);
            }
        };
    }

    /// <summary>Advances the time by a number of milliseconds, and executes the timers that are
    /// due.</summary>
    public void AdvanceTime(long millis)
    {
        AdvanceTimeWithoutRunningCallables(millis);
        ExecuteCallables();
    }

    public void AdvanceTimeWithoutRunningCallables(long millis) =>
        _clock.AdvanceTime(TimeSpan.FromMilliseconds(millis));

    public void ExecuteCallables()
    {
        long currentTimestamp = _clock.RelativeTimeNanos();
        while (_actions.MinBy(action => action.Timestamp) is { } next && next.Timestamp <= currentTimestamp)
        {
            _actions.Remove(next);
            next.Task();
        }
    }

    public override long AbsoluteTimeMillis() => _clock.AbsoluteTimeMillis();

    public override long RelativeTimeMillis() => _clock.RelativeTimeMillis();

    public override long RelativeTimeNanos() => _clock.RelativeTimeNanos();

    private sealed record DelayedAction(long Timestamp, Action Task);
}
