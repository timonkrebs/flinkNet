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

using FlinkNet.Annotations;
using FlinkNet.Runtime.Concurrent;
using FlinkNet.Util.Clocks;
using FlinkNet.Util.Concurrent;
using IProcessingTimeCallback = FlinkNet.Api.Common.Operators.IProcessingTimeService.IProcessingTimeCallback;

namespace FlinkNet.Streaming.Runtime.Tasks;

/// <summary>The <see cref="IProcessingTimeService"/> of one operator. Its timers can be stopped without
/// affecting those of other operators.</summary>
/// <param name="timerService">Executes the timers of all operators</param>
/// <param name="processingTimeCallbackWrapper">Decides how a callback is executed, for example by the
/// mailbox</param>
[Internal]
internal sealed class ProcessingTimeServiceImpl(
    ITimerService timerService,
    Func<IProcessingTimeCallback, IProcessingTimeCallback> processingTimeCallbackWrapper)
    : IProcessingTimeService
{
    private readonly TaskCompletionSource _quiesceCompletedFuture =
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    private int _numRunningTimers;

    private volatile bool _isQuiesced;

    /// <inheritdoc/>
    public Clock Clock => timerService.Clock;

    /// <inheritdoc/>
    public long GetCurrentProcessingTime() => timerService.GetCurrentProcessingTime();

    /// <inheritdoc/>
    public IScheduledFuture RegisterTimer(long timestamp, IProcessingTimeCallback target) =>
        _isQuiesced
            ? new NeverCompleteFuture()
            : timerService.RegisterTimer(timestamp, AddQuiesceProcessingToCallback(target));

    /// <inheritdoc/>
    public IScheduledFuture ScheduleAtFixedRate(
        IProcessingTimeCallback callback, long initialDelay, long period) =>
        _isQuiesced
            ? new NeverCompleteFuture()
            : timerService.ScheduleAtFixedRate(
                AddQuiesceProcessingToCallback(callback), initialDelay, period);

    /// <inheritdoc/>
    public IScheduledFuture ScheduleWithFixedDelay(
        IProcessingTimeCallback callback, long initialDelay, long period) =>
        _isQuiesced
            ? new NeverCompleteFuture()
            : timerService.ScheduleWithFixedDelay(
                AddQuiesceProcessingToCallback(callback), initialDelay, period);

    /// <inheritdoc/>
    public Task Quiesce()
    {
        if (!_isQuiesced)
        {
            _isQuiesced = true;

            // The number has to be read after the flag has been written.
            if (Interlocked.CompareExchange(ref _numRunningTimers, 0, 0) == 0)
            {
                FutureUtils.Complete(_quiesceCompletedFuture);
            }
        }
        return _quiesceCompletedFuture.Task;
    }

    private QuiesceAwareCallback AddQuiesceProcessingToCallback(IProcessingTimeCallback callback)
    {
        ArgumentNullException.ThrowIfNull(callback);
        return new QuiesceAwareCallback(this, processingTimeCallbackWrapper(callback));
    }

    private sealed class QuiesceAwareCallback(
        ProcessingTimeServiceImpl service, IProcessingTimeCallback callback) : IProcessingTimeCallback
    {
        public void OnProcessingTime(long time)
        {
            if (service._isQuiesced)
            {
                return;
            }

            Interlocked.Increment(ref service._numRunningTimers);
            try
            {
                // double check to deal with the race condition:
                // before executing the previous line to increase the number of running timers,
                // the quiesce-completed future is already completed as the number of running
                // timers is 0 and "quiesced" is true
                if (!service._isQuiesced)
                {
                    callback.OnProcessingTime(time);
                }
            }
            finally
            {
                if (Interlocked.Decrement(ref service._numRunningTimers) == 0 && service._isQuiesced)
                {
                    FutureUtils.Complete(service._quiesceCompletedFuture);
                }
            }
        }
    }
}
