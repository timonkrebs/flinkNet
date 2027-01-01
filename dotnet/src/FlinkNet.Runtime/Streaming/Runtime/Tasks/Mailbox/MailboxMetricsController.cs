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
using FlinkNet.Api.Common.Operators;
using FlinkNet.Metrics;
using FlinkNet.Util.Clocks;

namespace FlinkNet.Streaming.Runtime.Tasks.Mailbox;

/// <summary>Mailbox metrics controller class. The use of mailbox metrics, in particular scheduling latency
/// measurements that require a <see cref="ITimerService"/>, induce (cyclic) dependencies between
/// <see cref="MailboxProcessor"/> and <see cref="StreamTask"/>. An instance of this class contains and gives
/// control over these dependencies.</summary>
/// <param name="latencyHistogram">Histogram of mailbox latency measurements.</param>
/// <param name="mailCounter">Counter for number of mails processed.</param>
[Internal]
public class MailboxMetricsController(IHistogram latencyHistogram, ICounter mailCounter)
{
    /// <summary>Default timer interval in milliseconds for triggering mailbox latency measurement.</summary>
    public const int DefaultLatencyMeasurementInterval = 1000;

    private ITimerService? _timerService;

    private IMailboxExecutor? _mailboxExecutor;

    private int _measurementInterval = DefaultLatencyMeasurementInterval;

    /// <summary>
    /// Sets up latency measurement with required <see cref="ITimerService"/> and
    /// <see cref="IMailboxExecutor"/>.
    ///
    /// <para>Note: For each instance, latency measurement can be set up only once.</para>
    /// </summary>
    /// <param name="timerService"><see cref="ITimerService"/> used for latency measurement.</param>
    /// <param name="mailboxExecutor"><see cref="IMailboxExecutor"/> used for latency measurement.</param>
    public void SetupLatencyMeasurement(ITimerService timerService, IMailboxExecutor mailboxExecutor)
    {
        if (IsLatencyMeasurementSetup)
        {
            throw new InvalidOperationException(
                "latency measurement has already been setup and cannot be setup twice");
        }
        _timerService = timerService;
        _mailboxExecutor = mailboxExecutor;
    }

    /// <summary>
    /// Starts mailbox latency measurement. This requires setup of latency measurement via
    /// <see cref="SetupLatencyMeasurement"/>. Latency is measured through execution of a mail that is
    /// triggered by default in the interval defined by <see cref="DefaultLatencyMeasurementInterval"/>.
    ///
    /// <para>Note: For each instance, latency measurement can be started only once.</para>
    /// </summary>
    public void StartLatencyMeasurement()
    {
        if (IsLatencyMeasurementStarted)
        {
            throw new InvalidOperationException("latency measurement has already been started");
        }
        if (!IsLatencyMeasurementSetup)
        {
            throw new InvalidOperationException(
                "timer service and mailbox executor must be setup for latency measurement");
        }
        ScheduleLatencyMeasurement();
        IsLatencyMeasurementStarted = true;
    }

    /// <summary>Indicates if latency measurement has been started.</summary>
    public bool IsLatencyMeasurementStarted { get; private set; }

    /// <summary>Indicates if latency measurement has been setup.</summary>
    public bool IsLatencyMeasurementSetup => _timerService is not null && _mailboxExecutor is not null;

    /// <summary>The <see cref="ICounter"/> for number of mails processed.</summary>
    public ICounter MailCounter { get; } = mailCounter;

    [VisibleForTesting]
    public void SetLatencyMeasurementInterval(int measurementInterval) =>
        _measurementInterval = measurementInterval;

    [VisibleForTesting]
    public void MeasureMailboxLatency()
    {
        long startTime = SystemClock.Instance.RelativeTimeMillis();
        _mailboxExecutor!.Execute(
            () =>
            {
                long endTime = SystemClock.Instance.RelativeTimeMillis();
                latencyHistogram.Update(endTime - startTime);
                ScheduleLatencyMeasurement();
            },
            "Measure mailbox latency metric");
    }

    private void ScheduleLatencyMeasurement() =>
        _timerService!.RegisterTimer(
            _timerService.GetCurrentProcessingTime() + _measurementInterval, _ => MeasureMailboxLatency());
}
