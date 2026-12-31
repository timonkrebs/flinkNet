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

using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Tests.Streaming.Runtime.Tasks;
using FlinkNet.Tests.TestUtils.Logging;
using Microsoft.Extensions.Logging;
using Xunit;

namespace FlinkNet.Tests.Streaming.Api.Operators;

/// <summary>Not in Java: tests for the <see cref="LatencyMarkerEmitter"/>. Those with a source are in
/// <c>SourceOperatorLatencyMetricsTest</c>.</summary>
public class LatencyMarkerEmitterTest
{
    /// <summary>A marker that can't be sent must not end the task.</summary>
    [Fact]
    public void TestFailuresAreOnlyLogged()
    {
        using var logger = new LoggerAuditing(typeof(LatencyMarkerEmitter), LogLevel.Warning);
        var timeService = new TestProcessingTimeService();
        timeService.SetCurrentTime(100);
        var operatorId = new OperatorID();
        var failure = new IOException("no marker at 110");
        var markers = new List<LatencyMarker>();
        using (new LatencyMarkerEmitter(
            timeService,
            marker =>
            {
                if (marker.MarkedTime == 110)
                {
                    throw failure;
                }
                markers.Add(marker);
            },
            10,
            operatorId,
            3))
        {
            timeService.SetCurrentTime(105);
            timeService.SetCurrentTime(110);
            timeService.SetCurrentTime(120);
        }
        timeService.SetCurrentTime(130);

        Assert.Equal(
            [new LatencyMarker(105, operatorId, 3), new LatencyMarker(120, operatorId, 3)], markers);
        Assert.Contains(logger.Events, logEvent => logEvent.Exception == failure);
        Assert.Equal(0, timeService.NumActiveTimers);
    }
}
