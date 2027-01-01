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
using FlinkNet.Runtime.Source.Event;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Runtime.Io;
using FlinkNet.Tests.Api.Connector.Source.Mocks;
using FlinkNet.Tests.Streaming.Api.Operators.Source;
using FlinkNet.Tests.Streaming.Util;
using Xunit;
using StreamWatermark = FlinkNet.Streaming.Api.Watermarks.Watermark;

namespace FlinkNet.Tests.Streaming.Api.Operators;

/// <summary>Unit test for the watermarks of splits in <see cref="SourceOperator{TOut,TSplit}"/>.</summary>
public class SourceOperatorWatermarksTest
{
    [Fact]
    public void TestPerPartitionWatermarksAfterRecovery()
    {
        using var context = new SourceOperatorTestContext
        {
            Reader = new MockSourceReader(usePerSplitOutputs: true),
            WatermarkStrategy = WatermarkStrategy
                .ForGenerator(
                    _ => new SourceOperatorAlignmentTest.PunctuatedGenerator(
                        SourceOperatorAlignmentTest.PunctuatedGenerator.GenerationMode.All))
                .WithTimestampAssigner((record, _) => record),
        };
        SourceOperator<int, MockSourceSplit> @operator = context.Open(
            new MockSourceSplit(0).AddRecord(1042).AddRecord(1044),
            new MockSourceSplit(1).AddRecord(42).AddRecord(44));
        var actualOutput = new CollectingDataOutput<int>();

        // after emitting the first element from the first split, there can not be watermark emitted, as a
        // watermark from the other split is still unknown.
        Assert.Equal(DataInputStatus.MoreAvailable, @operator.EmitNext(actualOutput));
        Assert.Empty(actualOutput.Events.OfType<StreamWatermark>());

        // after emitting two more elements (in this order: [1042, 1044, 42] but order doesn't matter for this
        // test), three in total, watermark 42 can be finally emitted
        Assert.Equal(DataInputStatus.MoreAvailable, @operator.EmitNext(actualOutput));
        Assert.Equal(DataInputStatus.MoreAvailable, @operator.EmitNext(actualOutput));
        Assert.Equal([new StreamWatermark(42)], actualOutput.Events.OfType<StreamWatermark>());
    }

    /// <summary>Not in Java: the watermark also waits for a split that is added while the source
    /// runs.</summary>
    [Fact]
    public void TestWatermarkWaitsForNewSplit()
    {
        using var context = new SourceOperatorTestContext
        {
            Reader = new MockSourceReader(
                WaitingForSplits.WaitUntilAllSplitsAssigned, usePerSplitOutputs: true),
            WatermarkStrategy = WatermarkStrategy
                .ForGenerator(_ => new OnEventTestWatermarkGenerator<int>())
                .WithTimestampAssigner((record, _) => record),
        };
        SourceOperator<int, MockSourceSplit> @operator =
            context.Open(new MockSourceSplit(0).AddRecord(1).AddRecord(5));
        var actualOutput = new CollectingDataOutput<int>();
        @operator.EmitNext(actualOutput);
        Assert.Equal([1], GetWatermarks());

        @operator.HandleOperatorEvent(
            new AddSplitEvent<MockSourceSplit>(
                [new MockSourceSplit(1).AddRecord(3)], new MockSourceSplitSerializer()));
        @operator.EmitNext(actualOutput);
        Assert.Equal([1, 5], actualOutput.Values);
        Assert.Equal([1], GetWatermarks());
        @operator.EmitNext(actualOutput);
        Assert.Equal([1, 5, 3], actualOutput.Values);
        Assert.Equal([1, 3], GetWatermarks());

        IEnumerable<long> GetWatermarks() =>
            actualOutput.Events.OfType<StreamWatermark>().Select(watermark => watermark.Timestamp);
    }
}
