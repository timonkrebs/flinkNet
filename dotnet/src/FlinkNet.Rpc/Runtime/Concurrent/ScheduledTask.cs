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

using FlinkNet.Util.Concurrent;

namespace FlinkNet.Runtime.Concurrent;

/// <summary>An action that an executor runs when a <see cref="TimerThread"/> says that it is due.</summary>
/// <param name="executor">Executes an action in the right thread</param>
internal abstract class ScheduledTask(Action<Action> executor) : TimerThread.Entry, IScheduledFuture
{
    public abstract Task Completion { get; }

    /// <summary>Creates a task that executes an action once.</summary>
    public static ScheduledTask<object?> Create(Action command, Action<Action> executor)
    {
        ArgumentNullException.ThrowIfNull(command);
        return new ScheduledTask<object?>(Run, executor);

        object? Run()
        {
            command();
            return null;
        }
    }

    public bool Cancel()
    {
        if (!TrySetCanceled())
        {
            return false;
        }
        TryRemove();
        return true;
    }

    protected internal override void OnDue() => executor(Run);

    protected internal override void OnClosed() => Cancel();

    protected abstract bool TrySetCanceled();

    /// <summary>Runs the action, unless it has been cancelled. It is only called by the executor.</summary>
    protected abstract void Run();
}

/// <summary>A function that is executed once.</summary>
internal sealed class ScheduledTask<T>(Func<T> function, Action<Action> executor)
    : ScheduledTask(executor), IScheduledFuture<T>
{
    private readonly TaskCompletionSource<T> _completion =
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    public override Task<T> Completion => _completion.Task;

    protected override bool TrySetCanceled() => _completion.TrySetCanceled();

    protected override void Run()
    {
        if (Completion.IsCompleted)
        {
            return;
        }
        T result;
        try
        {
            result = function();
        }
        catch (Exception e)
        {
            using (Interruption.Delay())
            {
                _completion.TrySetException(e);
            }
            return;
        }
        using (Interruption.Delay())
        {
            _completion.TrySetResult(result);
        }
    }
}

/// <summary>An action that is executed again and again.</summary>
/// <param name="command">The action</param>
/// <param name="executor">Executes an action in the right thread</param>
/// <param name="timer">Waits until the action is due the next time</param>
/// <param name="period">The time between two executions</param>
/// <param name="isFixedRate">Whether the period is from start to start, instead of from the end of an
/// execution to the start of the next</param>
internal sealed class PeriodicTask(
    Action command, Action<Action> executor, TimerThread timer, TimeSpan period, bool isFixedRate)
    : ScheduledTask(executor)
{
    private readonly TaskCompletionSource _completion =
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    private long _dueTime;

    public override Task Completion => _completion.Task;

    public PeriodicTask Start(TimeSpan initialDelay)
    {
        TryStart(initialDelay);
        return this;
    }

    /// <summary>Waits for the first execution.</summary>
    /// <returns>false if the <see cref="TimerThread"/> has been closed. The action is cancelled
    /// then.</returns>
    public bool TryStart(TimeSpan initialDelay) => Schedule(TimerThread.GetDueTime(initialDelay));

    protected override bool TrySetCanceled() => _completion.TrySetCanceled();

    protected override void Run()
    {
        if (Completion.IsCompleted)
        {
            return;
        }
        try
        {
            command();
        }
        catch (Exception e)
        {
            using (Interruption.Delay())
            {
                _completion.TrySetException(e);
            }
            return;
        }
        Schedule(isFixedRate ? TimerThread.Add(_dueTime, period) : TimerThread.GetDueTime(period));
    }

    private bool Schedule(long dueTime)
    {
        _dueTime = dueTime;
        if (Completion.IsCompleted || timer.TryAdd(this, dueTime))
        {
            return true;
        }
        Cancel();
        return false;
    }
}
