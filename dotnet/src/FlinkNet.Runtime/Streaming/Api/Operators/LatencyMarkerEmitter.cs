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
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Util.Concurrent;
using Microsoft.Extensions.Logging;
using IProcessingTimeService = FlinkNet.Streaming.Runtime.Tasks.IProcessingTimeService;

namespace FlinkNet.Streaming.Api.Operators;

/// <summary>A small helper class to periodically emit <see cref="LatencyMarker"/>.</summary>
[Internal]
internal sealed class LatencyMarkerEmitter : IDisposable
{
    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(LatencyMarkerEmitter));

    private readonly IScheduledFuture _latencyMarkTimer;

    /// <param name="processingTimeService">Calls the emitter periodically, and has the time for the
    /// markers.</param>
    /// <param name="emitLatencyMarker">Emits a marker.</param>
    /// <param name="latencyTrackingInterval">The interval in milliseconds.</param>
    /// <param name="operatorId">The operator that emits the markers.</param>
    /// <param name="subtaskIndex">The index of the subtask that emits the markers.</param>
    public LatencyMarkerEmitter(
        IProcessingTimeService processingTimeService,
        Action<LatencyMarker> emitLatencyMarker,
        long latencyTrackingInterval,
        OperatorID operatorId,
        int subtaskIndex)
    {
        _latencyMarkTimer = processingTimeService.ScheduleWithFixedDelay(
            _ =>
            {
                try
                {
                    emitLatencyMarker(
                        new LatencyMarker(
                            processingTimeService.GetCurrentProcessingTime(), operatorId, subtaskIndex));
                }
                catch (Exception e)
                {
                    // we catch the exceptions here so that we don't trigger the processing timer services
                    // async exception handler
                    Log.LogWarning(e, "Error while emitting latency marker.");
                }
            },
            0L,
            latencyTrackingInterval);
    }

    public void Dispose() => _latencyMarkTimer.Cancel();
}
