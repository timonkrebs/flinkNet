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

using FlinkNet.Api.Common.EventTime;
using FlinkNet.Streaming.Api.Operators.Source;
using FlinkNet.Streaming.Runtime.WatermarkStatuses;
using FlinkNet.Tests.Streaming.Util;
using Xunit;
using StreamWatermark = FlinkNet.Streaming.Api.Watermarks.Watermark;

namespace FlinkNet.Tests.Streaming.Api.Operators.Source;

/// <summary>Unit tests for the <see cref="WatermarkToDataOutput"/>.</summary>
public class WatermarkToDataOutputTest
{
    [Fact]
    public void TestInitialZeroWatermark()
    {
        var testingOutput = new CollectingDataOutput<object>();
        var watermarkOutput = new WatermarkToDataOutput(testingOutput);
        watermarkOutput.EmitWatermark(new Watermark(0));

        Assert.Equal([new StreamWatermark(0)], testingOutput.Events);
    }

    [Fact]
    public void TestWatermarksDoNotRegress()
    {
        var testingOutput = new CollectingDataOutput<object>();
        var watermarkOutput = new WatermarkToDataOutput(testingOutput);
        watermarkOutput.EmitWatermark(new Watermark(12));
        watermarkOutput.EmitWatermark(new Watermark(17));
        watermarkOutput.EmitWatermark(new Watermark(10));
        watermarkOutput.EmitWatermark(new Watermark(18));
        watermarkOutput.EmitWatermark(new Watermark(17));
        watermarkOutput.EmitWatermark(new Watermark(18));

        Assert.Equal(
            [new StreamWatermark(12), new StreamWatermark(17), new StreamWatermark(18)],
            testingOutput.Events);
    }

    [Fact]
    public void BecomingActiveEmitsStatus()
    {
        var testingOutput = new CollectingDataOutput<object>();
        var watermarkOutput = new WatermarkToDataOutput(testingOutput);
        watermarkOutput.MarkIdle();
        watermarkOutput.EmitWatermark(new Watermark(100));

        Assert.Equal(
            [WatermarkStatus.Idle, WatermarkStatus.Active, new StreamWatermark(100)], testingOutput.Events);
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestListener()
    {
        var testingOutput = new CollectingDataOutput<object>();
        var listener = new RecordingListener();
        var watermarkOutput = new WatermarkToDataOutput(testingOutput, listener);
        watermarkOutput.MarkActive();
        watermarkOutput.EmitWatermark(new Watermark(10));
        watermarkOutput.EmitWatermark(new Watermark(10));
        watermarkOutput.MarkIdle();
        watermarkOutput.MarkIdle();
        watermarkOutput.EmitWatermark(new Watermark(20));

        Assert.Equal(["10", "idle: True", "20", "idle: False"], listener.Calls);
        Assert.Equal(
            [new StreamWatermark(10), WatermarkStatus.Idle, WatermarkStatus.Active, new StreamWatermark(20)],
            testingOutput.Events);
    }

    private sealed class RecordingListener : TimestampsAndWatermarks.IWatermarkUpdateListener
    {
        public List<string> Calls { get; } = [];

        public void UpdateIdle(bool isIdle) => Calls.Add($"idle: {isIdle}");

        public void UpdateCurrentEffectiveWatermark(long watermark) => Calls.Add($"{watermark}");

        public void UpdateCurrentSplitWatermark(string splitId, long watermark) =>
            throw new NotSupportedException();

        public void UpdateCurrentSplitIdle(string splitId, bool idle) => throw new NotSupportedException();

        public void SplitFinished(string splitId) => throw new NotSupportedException();
    }
}
