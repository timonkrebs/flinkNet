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
using FlinkNet.Api.Connector.Source;
using FlinkNet.Streaming.Api.Operators.Source;
using FlinkNet.Streaming.Runtime.Io;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Streaming.Runtime.Tasks;
using FlinkNet.Streaming.Runtime.WatermarkStatuses;
using FlinkNet.Tests.Streaming.Util;
using FlinkNet.Util.Clocks;
using Xunit;
using StreamWatermark = FlinkNet.Streaming.Api.Watermarks.Watermark;

namespace FlinkNet.Tests.Streaming.Api.Operators.Source;

/// <summary>Tests for the <see cref="SourceOutputWithWatermarks{T}"/>.</summary>
public class SourceOutputWithWatermarksTest
{
    /// <summary>Creates a new SourceOutputWithWatermarks that emits records and watermarks to the same
    /// output.</summary>
    private static SourceOutputWithWatermarks<T> CreateWithSameOutputs<T>(
        IDataOutput<T> recordsAndWatermarksOutput,
        ITimestampAssigner<T> timestampAssigner,
        IWatermarkGenerator<T> watermarkGenerator)
    {
        var watermarkOutput = new WatermarkToDataOutput(recordsAndWatermarksOutput);
        return new SourceOutputWithWatermarks<T>(
            recordsAndWatermarksOutput,
            watermarkOutput,
            watermarkOutput,
            timestampAssigner,
            watermarkGenerator);
    }

    [Fact]
    public void TestNoTimestampValue()
    {
        var dataOutput = new CollectingDataOutput<int>();
        SourceOutputWithWatermarks<int> output = CreateWithSameOutputs(
            dataOutput, new RecordTimestampAssigner<int>(), new NoWatermarksGenerator<int>());
        output.Collect(17);

        var record = Assert.IsType<StreamRecord<int>>(Assert.Single(dataOutput.Events));
        Assert.Equal(17, record.Value);
        Assert.Equal(TimestampAssigner.NoTimestamp, record.Timestamp);
    }

    [Fact]
    public void EventsAreBeforeWatermarks()
    {
        var dataOutput = new CollectingDataOutput<int>();
        SourceOutputWithWatermarks<int> output = CreateWithSameOutputs(
            dataOutput, new RecordTimestampAssigner<int>(), new OnEventTestWatermarkGenerator<int>());
        output.Collect(42, 12345);

        Assert.Equal([new StreamRecord<int>(42, 12345), new StreamWatermark(12345)], dataOutput.Events);
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestPeriodicWatermarksHaveTheirOwnOutput()
    {
        var records = new CollectingDataOutput<int>();
        var periodicWatermarks = new CollectingDataOutput<int>();
        var output = new SourceOutputWithWatermarks<int>(
            records,
            new WatermarkToDataOutput(records),
            new WatermarkToDataOutput(periodicWatermarks),
            new RecordTimestampAssigner<int>(),
            new OnPeriodicTestWatermarkGenerator<int>());
        output.Collect(1, 10);
        output.EmitPeriodicWatermark();
        output.EmitWatermark(new Watermark(20));
        output.MarkIdle();
        output.MarkActive();

        Assert.Equal(
            [
                new StreamRecord<int>(1, 10),
                new StreamWatermark(20),
                WatermarkStatus.Idle,
                WatermarkStatus.Active,
            ],
            records.Events);
        Assert.Equal([new StreamWatermark(10)], periodicWatermarks.Events);
    }

    /// <summary>Not in Java. Exceptions of the next operators must not be mistaken for those of the
    /// reader.</summary>
    [Fact]
    public void TestExceptionsOfNextOperatorsAreWrapped()
    {
        var failure = new IOException("connection lost");
        IReaderOutput<int> timestampsOnly = TimestampsAndWatermarks.CreateNoOpEventTimeLogic(
                WatermarkStrategy.NoWatermarks<int>(),
                FlinkNet.Metrics.Groups.UnregisteredMetricsGroup.CreateOperatorMetricGroup(),
                SystemClock.Instance)
            .CreateMainOutput(new FailingOutput(failure), null!);
        var watermarks = new WatermarkToDataOutput(new FailingOutput(failure));
        SourceOutputWithWatermarks<int> output = CreateWithSameOutputs(
            new FailingOutput(failure), new RecordTimestampAssigner<int>(), new NoWatermarksGenerator<int>());

        Assert.All(
            new Action[]
            {
                () => output.Collect(1),
                () => timestampsOnly.Collect(1),
                () => watermarks.EmitWatermark(new Watermark(1)),
                watermarks.MarkIdle,
            },
            action => Assert.Same(
                failure, Assert.Throws<ExceptionInChainedOperatorException>(action).InnerException));
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestExceptionsAreWrappedOnlyOnce()
    {
        var failure = new ExceptionInChainedOperatorException(new IOException("connection lost"));
        SourceOutputWithWatermarks<int> output = CreateWithSameOutputs(
            new FailingOutput(failure), new RecordTimestampAssigner<int>(), new NoWatermarksGenerator<int>());
        var watermarks = new WatermarkToDataOutput(new FailingOutput(failure));

        Assert.Same(failure, Assert.Throws<ExceptionInChainedOperatorException>(() => output.Collect(1)));
        Assert.Same(
            failure,
            Assert.Throws<ExceptionInChainedOperatorException>(
                () => watermarks.EmitWatermark(new Watermark(1))));
    }

    /// <summary>Not in Java: without watermarks, all splits share the output, and only records are
    /// emitted.</summary>
    [Fact]
    public void TestTimestampsOnly()
    {
        ITimestampsAndWatermarks<int> logic = TimestampsAndWatermarks.CreateNoOpEventTimeLogic(
            WatermarkStrategy.ForGenerator(_ => new OnEventTestWatermarkGenerator<int>())
                .WithTimestampAssigner((record, timestamp) => record + timestamp),
            FlinkNet.Metrics.Groups.UnregisteredMetricsGroup.CreateOperatorMetricGroup(),
            SystemClock.Instance);
        var dataOutput = new CollectingDataOutput<int>();
        IReaderOutput<int> output = logic.CreateMainOutput(dataOutput, null!);
        ISourceOutput<int> splitOutput = output.CreateOutputForSplit("1");
        logic.StartPeriodicWatermarkEmits();
        logic.PauseOrResumeSplits(["1"], []);
        splitOutput.Collect(1, 10);
        splitOutput.EmitWatermark(new Watermark(20));
        splitOutput.MarkIdle();
        splitOutput.MarkActive();
        output.ReleaseOutputForSplit("1");
        output.Collect(2, 20);
        logic.EmitImmediateWatermark();
        logic.StopPeriodicWatermarkEmits();

        Assert.Same(output, splitOutput);
        Assert.Equal([new StreamRecord<int>(1, 11), new StreamRecord<int>(2, 22)], dataOutput.Events);
    }

    private sealed class FailingOutput(Exception failure) : IDataOutput<int>
    {
        public void EmitRecord(StreamRecord<int> streamRecord) => throw failure;

        public void EmitWatermark(StreamWatermark watermark) => throw failure;

        public void EmitWatermarkStatus(WatermarkStatus watermarkStatus) => throw failure;

        public void EmitLatencyMarker(LatencyMarker latencyMarker) => throw failure;

        public void EmitRecordAttributes(RecordAttributes recordAttributes) => throw failure;

        public void EmitWatermark(FlinkNet.Runtime.Event.WatermarkEvent watermark) => throw failure;
    }
}
