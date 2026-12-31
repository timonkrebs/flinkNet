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

using FlinkNet.Api.Common;
using FlinkNet.Configuration;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Tests.Api.Connector.Source.Mocks;
using FlinkNet.Tests.Streaming.Api.Operators;
using FlinkNet.Tests.Streaming.Util;
using Xunit;

namespace FlinkNet.Tests.Streaming.Runtime.Operators;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>Tests for the emission of latency markers by <see cref="SourceOperator{TOut,TSplit}"/>
/// operators.</summary>
public class SourceOperatorLatencyMetricsTest
{
    private const long MaxProcessingTime = 100;

    private const long LatencyMarkInterval = 10;

    /// <summary>Verifies that latency metrics can be enabled and disabled via the
    /// <see cref="ExecutionConfig"/> and, if this one doesn't say anything, via the configuration. By
    /// default, no latency metrics are emitted.</summary>
    /// <param name="executionConfigInterval">The interval in the <see cref="ExecutionConfig"/>, or
    /// null.</param>
    /// <param name="configurationInterval">The interval in the configuration, or null.</param>
    /// <param name="expectMarkers">Whether the source has to emit markers.</param>
    [Theory]
    [InlineData(null, null, false)]
    [InlineData(LatencyMarkInterval, null, true)]
    [InlineData(null, LatencyMarkInterval, true)]
    [InlineData(LatencyMarkInterval, 0L, true)]
    [InlineData(0L, LatencyMarkInterval, false)]
    public void TestLatencyMarkEmission(
        long? executionConfigInterval, long? configurationInterval, bool expectMarkers)
    {
        var executionConfig = new ExecutionConfig();
        if (executionConfigInterval is { } interval)
        {
            executionConfig.SetLatencyTrackingInterval(interval);
        }
        var configuration = new Configuration();
        if (configurationInterval is { } milliseconds)
        {
            configuration.Set(MetricOptions.LatencyInterval, TimeSpan.FromMilliseconds(milliseconds));
        }
        using var context = new SourceOperatorTestContext
        {
            Reader = new MockSourceReader(WaitingForSplits.WaitUntilAllSplitsAssigned),
            Environment = SourceOperatorTestContext.CreateEnvironment(executionConfig, configuration),
        };
        context.TimeService.SetCurrentTime(0);
        SourceOperator<int, MockSourceSplit> @operator = context.Open();
        var output = new CollectingDataOutput<int>();
        for (long processingTime = 0; processingTime <= MaxProcessingTime; processingTime++)
        {
            context.TimeService.SetCurrentTime(processingTime);
            @operator.EmitNext(output);
        }

        var expectedOutput = new List<object>();
        if (expectMarkers)
        {
            // The first poll creates the output, so the first marker comes afterwards.
            AddMarker(1);
            for (long time = LatencyMarkInterval; time <= MaxProcessingTime; time += LatencyMarkInterval)
            {
                AddMarker(time);
            }
        }
        Assert.Equal(expectedOutput, output.Events);

        // Not in Java
        @operator.Finish();
        output.Events.Clear();
        context.TimeService.Advance(MaxProcessingTime);
        Assert.Empty(output.Events);

        void AddMarker(long time) =>
            expectedOutput.Add(
                new LatencyMarker(time, context.OperatorID, SourceOperatorTestContext.SubtaskIndex));
    }
}
