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
using FlinkNet.Annotations;
using FlinkNet.Runtime.Concurrent;
using FlinkNet.Util.Clocks;
using FlinkNet.Util.Concurrent;
using Microsoft.Extensions.Logging;
using IProcessingTimeCallback = FlinkNet.Api.Common.Operators.IProcessingTimeService.IProcessingTimeCallback;

namespace FlinkNet.Streaming.Runtime.Tasks;

/// <summary>
/// A <see cref="ITimerService"/> which assigns as current processing time the result of calling
/// <see cref="DateTimeOffset.UtcNow"/> and registers timers using a <see cref="TimerThread"/>.
///
/// <para>PORT NOTE: shutting down the service cancels the futures of the timers that are still waiting. In
/// Java, whoever waits for one of them then waits forever.</para>
/// </summary>
[Internal]
public class SystemProcessingTimeService : ITimerService
{
    private const int StatusAlive = 0;
    private const int StatusQuiesced = 1;
    private const int StatusShutdown = 2;

    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(SystemProcessingTimeService));

    /// <summary>The thread that schedules and calls the triggers of this task.</summary>
    private readonly TimerThread _timerThread;

    private readonly Action<Exception> _exceptionHandler;

    private int _status = StatusAlive;

    /// <summary>Creates a service.</summary>
    /// <param name="exceptionHandler">called when an
    /// <see cref="IProcessingTimeCallback"/> throws an
    /// exception.</param>
    /// <param name="threadName">The name of the thread that calls the callbacks</param>
    internal SystemProcessingTimeService(
        Action<Exception> exceptionHandler, string threadName = "system-processing-time")
    {
        ArgumentNullException.ThrowIfNull(exceptionHandler);
        _exceptionHandler = exceptionHandler;
        _timerThread = new TimerThread(threadName);
    }

    /// <summary>safety net to destroy the thread</summary>
    ~SystemProcessingTimeService() => _timerThread?.DisposeAndInterrupt();

    /// <inheritdoc/>
    public Clock Clock => SystemClock.Instance;

    /// <inheritdoc/>
    public long GetCurrentProcessingTime() => Clock.AbsoluteTimeMillis();

    /// <summary>Registers a task to be executed no sooner than time <paramref name="timestamp"/>, but without
    /// strong guarantees of order.</summary>
    /// <param name="timestamp">Time when the task is to be enabled (in processing time)</param>
    /// <param name="callback">The task to be executed</param>
    /// <returns>The future that represents the scheduled task. This always returns some future, even if the
    /// timer was shut down</returns>
    public IScheduledFuture RegisterTimer(long timestamp, IProcessingTimeCallback callback)
    {
        long delay =
            ProcessingTimeServiceUtil.GetProcessingTimeDelay(timestamp, GetCurrentProcessingTime());
        var task = ScheduledTask.Create(
            CreateCallback(callback, timestamp, period: 0, isFixedDelay: false).Run, RunInTimerThread);

        // we directly try to register the timer and only react to the status if that fails
        return _timerThread.TryAdd(task, ToTimeSpan(delay)) ? task : HandleRejectedTimer();
    }

    /// <inheritdoc/>
    public IScheduledFuture ScheduleAtFixedRate(
        IProcessingTimeCallback callback, long initialDelay, long period) =>
        ScheduleRepeatedly(callback, initialDelay, period, isFixedDelay: false);

    /// <inheritdoc/>
    public IScheduledFuture ScheduleWithFixedDelay(
        IProcessingTimeCallback callback, long initialDelay, long period) =>
        ScheduleRepeatedly(callback, initialDelay, period, isFixedDelay: true);

    private IScheduledFuture ScheduleRepeatedly(
        IProcessingTimeCallback callback, long initialDelay, long period, bool isFixedDelay)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(period);
        long nextTimestamp = GetCurrentProcessingTime() + initialDelay;
        var task = new PeriodicTask(
            CreateCallback(callback, nextTimestamp, period, isFixedDelay).Run,
            RunInTimerThread,
            _timerThread,
            ToTimeSpan(period),
            isFixedRate: !isFixedDelay);

        // we directly try to register the timer and only react to the status if that fails
        return task.TryStart(ToTimeSpan(initialDelay)) ? task : HandleRejectedTimer();
    }

    private NeverCompleteFuture HandleRejectedTimer() =>
        Volatile.Read(ref _status) == StatusQuiesced
            ? new NeverCompleteFuture()
            : throw new InvalidOperationException("Timer service is shut down");

    private static void RunInTimerThread(Action action) => action();

    /// <summary>Converts milliseconds to a time span, which has a smaller range.</summary>
    private static TimeSpan ToTimeSpan(long milliseconds) =>
        milliseconds <= 0 ? TimeSpan.Zero
        : milliseconds >= TimeSpan.MaxValue.Ticks / TimeSpan.TicksPerMillisecond ? TimeSpan.MaxValue
        : new TimeSpan(milliseconds * TimeSpan.TicksPerMillisecond);

    /// <summary>Returns true if the service has neither been shut down nor quiesced, false
    /// otherwise.</summary>
    [VisibleForTesting]
    internal bool IsAlive => Volatile.Read(ref _status) == StatusAlive;

    /// <inheritdoc/>
    public bool IsTerminated => Volatile.Read(ref _status) == StatusShutdown;

    /// <inheritdoc/>
    public Task Quiesce()
    {
        if (Interlocked.CompareExchange(ref _status, StatusQuiesced, StatusAlive) == StatusAlive)
        {
            _timerThread.Dispose();
        }
        return _timerThread.Completion;
    }

    /// <inheritdoc/>
    public void ShutdownService()
    {
        if (Interlocked.Exchange(ref _status, StatusShutdown) != StatusShutdown)
        {
            _timerThread.DisposeAndInterrupt();
            GC.SuppressFinalize(this);
        }
    }

    /// <summary>Shuts down and clean up the timer service provider hard and immediately. This does wait for
    /// all timers to complete or until the time limit is exceeded. Any call to register a timer will result
    /// in a hard exception after calling this method.</summary>
    /// <param name="timeout">time to wait for termination.</param>
    /// <returns>true if this timer service and all pending timers are terminated and false if the timeout
    /// elapsed before this happened.</returns>
    [VisibleForTesting]
    internal bool ShutdownAndAwaitPending(TimeSpan timeout)
    {
        ShutdownService();
        return _timerThread.Join(timeout);
    }

    /// <inheritdoc/>
    public bool ShutdownServiceUninterruptible(long timeoutMs)
    {
        long start = Stopwatch.GetTimestamp();
        TimeSpan timeout = TimeSpan.FromMilliseconds(Math.Clamp(timeoutMs, 0, int.MaxValue));

        bool shutdownComplete = false;
        bool receivedInterrupt = false;

        TimeSpan timeLeft = timeout;
        do
        {
            try
            {
                // wait for a reasonable time for all pending timer threads to finish
                shutdownComplete = ShutdownAndAwaitPending(timeLeft);
            }
            catch (ThreadInterruptedException e)
            {
                receivedInterrupt = true;
                Log.LogTrace(e, "Intercepted attempt to interrupt timer service shutdown.");
            }
            timeLeft = timeout - Stopwatch.GetElapsedTime(start);
        }
        while (timeLeft > TimeSpan.Zero && !shutdownComplete);

        if (receivedInterrupt)
        {
            Thread.CurrentThread.Interrupt();
        }

        return shutdownComplete;
    }

    [VisibleForTesting]
    internal int NumTasksScheduled => _timerThread.Count;

    private Callback CreateCallback(
        IProcessingTimeCallback callback, long timestamp, long period, bool isFixedDelay)
    {
        ArgumentNullException.ThrowIfNull(callback);
        return new Callback(_timerThread, _exceptionHandler, callback, timestamp, period, isFixedDelay);
    }

    /// <summary>Calls a callback. It does not know the service, so that waiting timers do not keep the
    /// finalizer of the service from running.</summary>
    private sealed class Callback(
        TimerThread timerThread,
        Action<Exception> exceptionHandler,
        IProcessingTimeCallback callback,
        long timestamp,
        long period,
        bool isFixedDelay)
    {
        private long _nextTimestamp = timestamp;

        public void Run()
        {
            if (timerThread.IsClosed)
            {
                return;
            }
            try
            {
                callback.OnProcessingTime(_nextTimestamp);
            }
            catch (Exception e)
            {
                exceptionHandler(e);
            }
            _nextTimestamp = isFixedDelay
                ? SystemClock.Instance.AbsoluteTimeMillis() + period
                : _nextTimestamp + period;
        }
    }
}
