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
using FlinkNet.Api.Common.EventTime;
using FlinkNet.Api.Common.Watermarks;
using FlinkNet.Api.Connector.Source;
using FlinkNet.Core.Io;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Metrics;
using FlinkNet.Runtime.Metrics.Groups;
using FlinkNet.Runtime.Source.Event;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Runtime.Io;
using FlinkNet.Tests.Api.Connector.Source.Mocks;
using FlinkNet.Tests.Streaming.Api.Operators.Source;
using FlinkNet.Tests.Streaming.Util;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Util;
using FlinkNet.Util.Clocks;
using Xunit;

namespace FlinkNet.Tests.Streaming.Api.Operators;

/// <summary>Tests what a <see cref="SourceOperator{TOut,TSplit}"/> offers to its reader, and that it closes
/// it. Not in Java.</summary>
public class SourceOperatorLifecycleTest
{
    [Fact]
    public void TestReaderContext()
    {
        ISourceReaderContext? readerContext = null;
        using var context = new SourceOperatorTestContext
        {
            CreateReader = newContext =>
            {
                Assert.Null(readerContext);
                readerContext = newContext;
                return new MockSourceReader();
            },
        };
        context.Open();
        // The reader is only created once.
        context.Operator.InitReader();

        Assert.NotNull(readerContext);
        Assert.Same(context.Operator.SourceMetricGroup, readerContext.GetMetricGroup());
        Assert.Same(context.Configuration, readerContext.GetConfiguration());
        Assert.Equal("localhost", readerContext.LocalHostName);
        Assert.Equal(SourceOperatorTestContext.SubtaskIndex, readerContext.IndexOfSubtask);
        Assert.Equal(SourceOperatorTestContext.Parallelism, readerContext.CurrentParallelism);
        var exception = Assert.Throws<NotSupportedException>(
            () => readerContext.EmitWatermark(new LongWatermark(1, "my-watermark")));
        Assert.Contains("my-watermark", exception.Message);

        context.Gateway.EventsSent.Clear();
        var sourceEvent = new TestSourceEvent();
        readerContext.SendSplitRequest();
        readerContext.SendSourceEventToCoordinator(sourceEvent);
        Assert.Equal(
            [new RequestSplitEvent("localhost"), new SourceEventWrapper(sourceEvent)],
            context.Gateway.EventsSent);
    }

    /// <summary>A reader can end what it waits for when the task is cancelled.</summary>
    [Fact]
    public void TestReaderGetsCancellationToken()
    {
        using var cancellation = new CancellationTokenSource();
        CancellationToken token = default;
        using var context = new SourceOperatorTestContext
        {
            Environment = SourceOperatorTestContext.CreateEnvironment(
                cancellationToken: cancellation.Token),
            CreateReader = readerContext =>
            {
                token = Assert.IsAssignableFrom<RichSourceReaderContext>(readerContext)
                    .RuntimeContext.CancellationToken;
                return new MockSourceReader();
            },
        };
        context.Open();

        Assert.Equal(cancellation.Token, token);
    }

    [Fact]
    public void TestCloseClosesReader()
    {
        var stateBackend = new RecordingStateBackend();
        var context = new SourceOperatorTestContext { StateBackend = stateBackend };
        context.Open();
        Assert.Equal(0, context.SourceReader.TimesClosed);
        Assert.Empty(stateBackend.OperatorStateBackendCalls);
        context.Dispose();

        Assert.Equal(1, context.SourceReader.TimesClosed);
        Assert.Contains("Dispose", stateBackend.OperatorStateBackendCalls);
    }

    /// <summary>A task closes its operators even if it couldn't open them.</summary>
    [Fact]
    public void TestCloseWithoutOpen()
    {
        var stateBackend = new RecordingStateBackend();
        var context = new SourceOperatorTestContext { StateBackend = stateBackend };
        context.Operator.InitReader();
        context.Dispose();

        Assert.False(context.SourceReader.IsStarted);
        Assert.Equal(1, context.SourceReader.TimesClosed);
        Assert.Contains("Dispose", stateBackend.OperatorStateBackendCalls);
    }

    /// <summary>In Java, the state isn't given back.</summary>
    [Fact]
    public void TestCloseIfReaderCannotBeClosed()
    {
        var failure = new IOException("connection lost");
        var stateBackend = new RecordingStateBackend();
        var context = new SourceOperatorTestContext
        {
            Reader = new UncloseableReader(failure),
            StateBackend = stateBackend,
        };
        context.Open();

        Assert.Same(failure, Assert.Throws<IOException>(context.Dispose));
        Assert.Contains("Dispose", stateBackend.OperatorStateBackendCalls);
    }

    [Fact]
    public void TestSplitsThatCannotBeRead()
    {
        using var context = new SourceOperatorTestContext();
        SourceOperator<int, MockSourceSplit> @operator = context.Open();
        var exception = Assert.Throws<FlinkRuntimeException>(
            () => @operator.HandleOperatorEvent(
                new AddSplitEvent<MockSourceSplit>([new MockSourceSplit(1)], new OtherVersionSerializer())));

        Assert.Equal("Failed to deserialize the splits.", exception.Message);
        Assert.Equal("Unknown version 7", Assert.IsType<IOException>(exception.InnerException).Message);
        Assert.Empty(context.SourceReader.AssignedSplits);
    }

    [Fact]
    public void TestUnknownEvent()
    {
        using var context = new SourceOperatorTestContext();
        SourceOperator<int, MockSourceSplit> @operator = context.Open();

        Assert.Throws<InvalidOperationException>(
            () => @operator.HandleOperatorEvent(new RequestSplitEvent()));
    }

    /// <summary>The records that a source reads are the ones that its task reads.</summary>
    [Fact]
    public void TestRecordsOfSourceAreInputOfTask()
    {
        using var context = new SourceOperatorTestContext();
        SourceOperator<int, MockSourceSplit> @operator = context.Open();
        TaskIOMetricGroup taskMetrics = context.Environment.MetricGroup.IOMetricGroup;
        @operator.SourceMetricGroup.IOMetricGroup.NumRecordsInCounter.Inc(3);
        @operator.SourceMetricGroup.IOMetricGroup.NumBytesInCounter.Inc(50);

        Assert.Equal(3, taskMetrics.NumRecordsInCounter.Count);
        Assert.Equal(50, taskMetrics.NumBytesInCounter.Count);
    }

    /// <summary>The operator tells its metrics when it has nothing to read.</summary>
    [Theory]
    [InlineData("opened", null)]
    [InlineData("without records", DataInputStatus.NothingAvailable)]
    [InlineData("without splits", DataInputStatus.EndOfData)]
    [InlineData("drained", DataInputStatus.EndOfData)]
    [InlineData("stopped", DataInputStatus.Stopped)]
    [InlineData("ended", DataInputStatus.EndOfInput)]
    public void TestIdleTime(string state, DataInputStatus? status)
    {
        var metrics = new TestTaskMetrics();
        using var context = new SourceOperatorTestContext
        {
            Reader = new MockSourceReader(WaitingForSplits.WaitUntilAllSplitsAssigned),
            Environment = SourceOperatorTestContext.CreateEnvironment(metricGroup: metrics.Group),
        };
        SourceOperator<int, MockSourceSplit> @operator = context.Open();
        var output = new CollectingDataOutput<int>();
        switch (state)
        {
            case "without splits":
                @operator.HandleOperatorEvent(new NoMoreSplitsEvent());
                break;
            case "drained":
                @operator.Stop(StopMode.Drain);
                break;
            case "stopped":
                @operator.Stop(StopMode.NoDrain);
                break;
            case "ended":
                @operator.Stop(StopMode.NoDrain);
                @operator.EmitNext(output);
                break;
        }
        if (status is not null)
        {
            @operator.SourceMetricGroup.RecordEmitted(1); // The source isn't idle any more.
            Assert.Equal(0, GetIdleTime());
            Assert.Equal(status, @operator.EmitNext(output));
        }

        Assert.True(SpinWait.SpinUntil(() => GetIdleTime() > 0, TimeSpan.FromSeconds(60)));

        long GetIdleTime() => metrics.GetGauge(MetricNames.SourceIdleTime, context.OperatorName);
    }

    /// <summary>A stopped source emits nothing more, neither watermarks nor latency markers.</summary>
    [Theory]
    [InlineData(StopMode.NoDrain, 0)]
    [InlineData(StopMode.Drain, 2)] // It still emits the last ones, and ends with Finish().
    public void TestTimersOfStoppedSource(StopMode mode, int numTimers)
    {
        using var context = new SourceOperatorTestContext
        {
            Reader = new MockSourceReader(WaitingForSplits.WaitUntilAllSplitsAssigned),
            WatermarkStrategy = WatermarkStrategy.ForMonotonousTimestamps<int>(),
            Environment = SourceOperatorTestContext.CreateEnvironment(
                new ExecutionConfig().SetLatencyTrackingInterval(1000)),
        };
        context.TimeService.SetCurrentTime(0);
        SourceOperator<int, MockSourceSplit> @operator = context.Open();
        @operator.EmitNext(new CollectingDataOutput<int>());
        Assert.Equal(2, context.TimeService.NumActiveTimers);

        @operator.Stop(mode);
        Assert.Equal(numTimers, context.TimeService.NumActiveTimers);
        @operator.Finish();
        Assert.Equal(0, context.TimeService.NumActiveTimers);
    }

    /// <summary>A reader only hears about splits if there are any.</summary>
    [Fact]
    public void TestOpenWithoutSplits()
    {
        var reader = new RecordingReader();
        using var context = new SourceOperatorTestContext { Reader = reader };
        context.Open();
        Assert.Equal(["start"], reader.Calls);
    }

    [Fact]
    public void TestOpenWithSplits()
    {
        var reader = new RecordingReader();
        using var context = new SourceOperatorTestContext { Reader = reader };
        context.Open(new MockSourceSplit(1), new MockSourceSplit(2));
        Assert.Equal(["add 2 splits", "start"], reader.Calls);
    }

    /// <summary>The clock of the operator stops while the task can't send its records. It is not told about
    /// that any more when the operator is closed.</summary>
    [Fact]
    public void TestInputActivityClock()
    {
        IRelativeClock? clock = null;
        var context = new SourceOperatorTestContext
        {
            Reader = new MockSourceReader(WaitingForSplits.WaitUntilAllSplitsAssigned),
            WatermarkStrategy = WatermarkStrategy.ForGenerator(
                generatorContext =>
                {
                    clock = generatorContext.GetInputActivityClock();
                    return new OnEventTestWatermarkGenerator<int>();
                }),
        };
        context.TimeService.SetCurrentTime(0);
        context.Open().EmitNext(new CollectingDataOutput<int>());
        TimerGauge backPressure =
            context.Environment.MetricGroup.IOMetricGroup.HardBackPressuredTimePerSecond;
        Assert.True(IsRunning());
        backPressure.MarkStart();
        Assert.False(IsRunning());
        backPressure.MarkEnd();
        Assert.True(IsRunning());

        context.Dispose();
        backPressure.MarkStart();
        Assert.True(IsRunning());

        bool IsRunning()
        {
            long before = clock!.RelativeTimeMillis();
            context.TimeService.Advance(10);
            return clock.RelativeTimeMillis() > before;
        }
    }

    private sealed class TestSourceEvent : ISourceEvent;

    private sealed class OtherVersionSerializer : ISimpleVersionedSerializer<MockSourceSplit>
    {
        public int Version => 7;

        public byte[] Serialize(MockSourceSplit split) => new MockSourceSplitSerializer().Serialize(split);

        public MockSourceSplit Deserialize(int version, byte[] serialized) =>
            throw new NotSupportedException();
    }

    private sealed class RecordingReader : MockSourceReader
    {
        public List<string> Calls { get; } = [];

        public override void Start() => Calls.Add("start");

        public override void AddSplits(IList<MockSourceSplit> splits) =>
            Calls.Add($"add {splits.Count} splits");
    }

    private sealed class UncloseableReader(Exception failure) : MockSourceReader
    {
        public override void Dispose()
        {
            base.Dispose();
            throw failure;
        }
    }
}
