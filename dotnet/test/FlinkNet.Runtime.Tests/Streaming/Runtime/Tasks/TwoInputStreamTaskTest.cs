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

using FlinkNet.Api.Common.Functions;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Configuration;
using FlinkNet.Metrics;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Event;
using FlinkNet.Runtime.Io;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.Metrics;
using FlinkNet.Streaming.Api.Functions.Co;
using FlinkNet.Streaming.Api.Graph;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Api.Operators.Co;
using FlinkNet.Streaming.Api.Watermarks;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Streaming.Runtime.Tasks;
using FlinkNet.Streaming.Runtime.WatermarkStatuses;
using FlinkNet.Tests.Streaming.Util;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Streaming.Runtime.Tasks;

using Configuration = FlinkNet.Configuration.Configuration;
using MapTask = TwoInputStreamTask<string, int, string>;
using StringTask = TwoInputStreamTask<string, string, string>;

/// <summary>
/// Tests for <see cref="TwoInputStreamTask{TIn1,TIn2,TOut}"/>.
///
/// <para>Note: We only use a <see cref="CoStreamMap{TIn1,TIn2,TOut}"/> operator here. We also test the
/// individual operators but Map is used as a representative to test TwoInputStreamTask, since
/// TwoInputStreamTask is used for all TwoInputStreamOperators.</para>
/// </summary>
public class TwoInputStreamTaskTest
{
    /// <summary>
    /// This test verifies that open() and close() are correctly called. This test also verifies that
    /// timestamps of emitted elements are correct. <see cref="CoStreamMap{TIn1,TIn2,TOut}"/> assigns the
    /// input timestamp to emitted elements.
    /// </summary>
    [Fact]
    public async Task TestOpenCloseAndTimestamps()
    {
        var checker = new SharedReference<LifeCycleChecker>(new LifeCycleChecker());
        RunningTask<MapTask> testHarness =
            new StreamTaskTestHarnessBuilder(CreateChain(new OpenCloseMapFunction(checker)))
                .AddInput(StringSerializer.Instance)
                .AddInput(IntSerializer.Instance)
                .Run(environment => new MapTask(environment));
        testHarness.WaitUntilRunning();

        testHarness.InputGates[0].SendElement(new StreamRecord<string>("Hello", 1), 0);
        // wait until the input is processed to ensure ordering of the output
        testHarness.WaitForInputProcessing();
        testHarness.InputGates[1].SendElement(new StreamRecord<int>(1337, 2), 0);
        testHarness.WaitForInputProcessing();
        Assert.Equal(
            [new StreamRecord<string>("Hello", 1), new StreamRecord<string>("1337", 2)], testHarness.Output);
        Assert.False(checker.Value.CloseCalled);

        testHarness.EndInput();
        await testHarness.Completion.OrTimeout();
        Assert.True(checker.Value.CloseCalled, "RichFunction methods were not called.");
    }

    /// <summary>This test verifies that watermarks and watermark statuses are correctly forwarded. This also
    /// checks whether watermarks are forwarded only when we have received watermarks from all inputs. The
    /// forwarded watermark must be the minimum of the watermarks of all active inputs.</summary>
    [Fact]
    public void TestWatermarkAndWatermarkStatusForwarding()
    {
        // with checkpoints, the task would wait for one at its end
        using StreamTaskMailboxTestHarness<MapTask> testHarness =
            CreateWithTwoChannels(withCheckpoints: false);
        var expectedOutput = new List<object>();

        testHarness.ProcessElement(new Watermark(0), 0, 0);
        testHarness.ProcessElement(new Watermark(0), 0, 1);
        testHarness.ProcessElement(new Watermark(0), 1, 0);
        // now the output should still be empty
        Assert.Empty(testHarness.Output);

        testHarness.ProcessElement(new Watermark(0), 1, 1);
        // now the watermark should have propagated, Map simply forward Watermarks
        expectedOutput.Add(new Watermark(0));
        Assert.Equal(expectedOutput, testHarness.Output);

        // contrary to checkpoint barriers these elements are not blocked by watermarks
        testHarness.ProcessElement(new StreamRecord<string>("Hello", 0), 0, 0);
        testHarness.ProcessElement(new StreamRecord<int>(42, 0), 1, 1);
        expectedOutput.Add(new StreamRecord<string>("Hello", 0));
        expectedOutput.Add(new StreamRecord<string>("42", 0));
        Assert.Equal(expectedOutput, testHarness.Output);

        testHarness.ProcessElement(new Watermark(4), 0, 0);
        testHarness.ProcessElement(new Watermark(3), 0, 1);
        testHarness.ProcessElement(new Watermark(3), 1, 0);
        testHarness.ProcessElement(new Watermark(2), 1, 1);
        // check whether we get the minimum of all the watermarks, this must also only occur in the output
        // after the two StreamRecords
        expectedOutput.Add(new Watermark(2));
        Assert.Equal(expectedOutput, testHarness.Output);

        // advance watermark from one of the inputs, now we should get a new one since the minimum increases
        testHarness.ProcessElement(new Watermark(4), 1, 1);
        expectedOutput.Add(new Watermark(3));
        Assert.Equal(expectedOutput, testHarness.Output);

        // advance the other two inputs, now we should get a new one since the minimum increases again
        testHarness.ProcessElement(new Watermark(4), 0, 1);
        testHarness.ProcessElement(new Watermark(4), 1, 0);
        expectedOutput.Add(new Watermark(4));
        Assert.Equal(expectedOutput, testHarness.Output);

        // test whether idle input channels are acknowledged correctly when forwarding watermarks
        testHarness.ProcessElement(WatermarkStatus.Idle, 0, 1);
        testHarness.ProcessElement(WatermarkStatus.Idle, 1, 0);
        testHarness.ProcessElement(new Watermark(6), 0, 0);
        // this watermark should be advanced first
        testHarness.ProcessElement(new Watermark(5), 1, 1);
        expectedOutput.Add(new Watermark(5));
        Assert.Equal(expectedOutput, testHarness.Output);
        // once this is acknowledged, watermark 6 should be forwarded
        testHarness.ProcessElement(WatermarkStatus.Idle, 1, 1);
        expectedOutput.Add(new Watermark(6));
        Assert.Equal(expectedOutput, testHarness.Output);

        // make all input channels idle and check that the operator's idle status is forwarded
        testHarness.ProcessElement(WatermarkStatus.Idle, 0, 0);
        expectedOutput.Add(WatermarkStatus.Idle);
        Assert.Equal(expectedOutput, testHarness.Output);

        // make some input channels active again and check that the operator's active status is forwarded only
        // once
        testHarness.ProcessElement(WatermarkStatus.Active, 1, 0);
        testHarness.ProcessElement(WatermarkStatus.Active, 0, 1);
        expectedOutput.Add(WatermarkStatus.Active);
        Assert.Equal(expectedOutput, testHarness.Output);

        testHarness.WaitForTaskCompletion();
        testHarness.FinishProcessing();
        expectedOutput.Add(new EndOfData(StopMode.Drain));
        Assert.Equal(expectedOutput, testHarness.Output);
    }

    /// <summary>This test verifies that checkpoint barriers are correctly forwarded.</summary>
    [Fact]
    public void TestCheckpointBarriers()
    {
        using StreamTaskMailboxTestHarness<MapTask> testHarness =
            CreateWithTwoChannels(withCheckpoints: true);

        testHarness.ProcessEvent(Barrier(0), 0, 0);
        // This one should go through
        testHarness.ProcessElement(new StreamRecord<string>("Ciao-0-0", 0), 0, 1);
        // These elements should be forwarded, since we did not yet receive a checkpoint barrier on that
        // input, only add to same input, otherwise we would not know the ordering of the output since the
        // Task might read the inputs in any order
        testHarness.ProcessElement(new StreamRecord<int>(11, 0), 1, 1);
        testHarness.ProcessElement(new StreamRecord<int>(111, 0), 1, 1);
        // Not in Java: this element comes after the barrier, and has to wait for the others.
        testHarness.ProcessElement(new StreamRecord<string>("Hello-0-0", 0), 0, 0);

        List<object> expectedOutput =
        [
            new StreamRecord<string>("Ciao-0-0", 0),
            new StreamRecord<string>("11", 0),
            new StreamRecord<string>("111", 0),
        ];
        // we should not yet see the barrier, only the elements from non-blocked input
        Assert.Equal(expectedOutput, testHarness.Output);

        testHarness.ProcessEvent(Barrier(0), 0, 1);
        testHarness.ProcessEvent(Barrier(0), 1, 0);
        Assert.Equal(expectedOutput, testHarness.Output);
        testHarness.ProcessEvent(Barrier(0), 1, 1);
        testHarness.WaitForTaskCompletion();

        // now we should see the barrier
        expectedOutput.Add(Barrier(0));
        expectedOutput.Add(new StreamRecord<string>("Hello-0-0", 0));
        Assert.Equal([.. expectedOutput, new EndOfData(StopMode.Drain)], testHarness.Output);
    }

    /// <summary>
    /// This test verifies that checkpoint barriers and barrier buffers work correctly with concurrent
    /// checkpoint barriers where one checkpoint is "overtaking" another checkpoint, i.e. some inputs receive
    /// barriers from an earlier checkpoint, thereby blocking, then all inputs receive barriers from a later
    /// checkpoint.
    ///
    /// <para>PORT NOTE: Java's test uses a task for any number of inputs, which isn't ported yet.</para>
    /// </summary>
    [Fact]
    public void TestOvertakingCheckpointBarriers()
    {
        using StreamTaskMailboxTestHarness<MapTask> testHarness =
            CreateWithTwoChannels(withCheckpoints: true);

        testHarness.ProcessEvent(Barrier(0), 0, 0);
        // These elements should be forwarded, since we did not yet receive a checkpoint barrier on that
        // input, only add to same input, otherwise we would not know the ordering of the output since the
        // Task might read the inputs in any order
        testHarness.ProcessElement(new StreamRecord<int>(42, 0), 1, 1);
        testHarness.ProcessElement(new StreamRecord<int>(1337, 0), 1, 1);
        List<object> expectedOutput =
            [new StreamRecord<string>("42", 0), new StreamRecord<string>("1337", 0)];
        // we should not yet see the barrier, only the two elements from non-blocked input
        Assert.Equal(expectedOutput, testHarness.Output);

        // Now give a later barrier to all inputs, this should unblock the first channel
        testHarness.ProcessEvent(Barrier(1), 0, 1);
        testHarness.ProcessEvent(Barrier(1), 0, 0);
        testHarness.ProcessEvent(Barrier(1), 1, 0);
        testHarness.ProcessEvent(Barrier(1), 1, 1);
        expectedOutput.Add(new CancelCheckpointMarker(0));
        expectedOutput.Add(Barrier(1));
        Assert.Equal(expectedOutput, testHarness.Output);

        // Then give the earlier barrier, these should be ignored
        testHarness.ProcessEvent(Barrier(0), 0, 1);
        testHarness.ProcessEvent(Barrier(0), 1, 0);
        testHarness.ProcessEvent(Barrier(0), 1, 1);
        testHarness.WaitForTaskCompletion();
        Assert.Equal([.. expectedOutput, new EndOfData(StopMode.Drain)], testHarness.Output);
    }

    [Fact]
    public void TestOperatorMetricReuse()
    {
        const int NumRecords1 = 5;
        const int NumRecords2 = 3;
        var metrics = new TestTaskMetrics();
        var chain = new TestChain();
        chain.Main(
                SimpleOperatorFactory.Of(new DuplicatingOperator()),
                StringSerializer.Instance,
                StringSerializer.Instance,
                StringSerializer.Instance)
            .Chain(new OneInputStreamTaskTest.DuplicatingOperator<string>(), StringSerializer.Instance)
            .Chain(new OneInputStreamTaskTest.DuplicatingOperator<string>(), StringSerializer.Instance)
            .Send();
        using StreamTaskMailboxTestHarness<StringTask> testHarness = CreateStringTask(chain, metrics);

        for (int x = 0; x < NumRecords1; x++)
        {
            testHarness.ProcessElement(new StreamRecord<string>("hello"), 0);
        }

        for (int x = 0; x < NumRecords2; x++)
        {
            testHarness.ProcessElement(new StreamRecord<string>("hello"), 1);
        }

        Assert.Equal(NumRecords1 + NumRecords2, metrics.Group.IOMetricGroup.NumRecordsInCounter.Count);
        Assert.Equal(
            (NumRecords1 + NumRecords2) * 2 * 2 * 2, metrics.Group.IOMetricGroup.NumRecordsOutCounter.Count);
        // Not in Java: the counters of the main operator
        Assert.Equal(
            NumRecords1 + NumRecords2, metrics.GetCounter(MetricNames.IoNumRecordsIn, "operator 0"));
        Assert.Equal(
            (NumRecords1 + NumRecords2) * 2, metrics.GetCounter(MetricNames.IoNumRecordsOut, "operator 0"));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    public void TestSkipExecutionsIfFinishedOnRestore(int firstInput)
    {
        using StreamTaskMailboxTestHarness<StringTask> testHarness = CreateFinishedOnRestore();

        testHarness.ProcessElement(Watermark.MaxWatermark, firstInput);
        // Not in Java: the other input isn't at its end yet
        Assert.Empty(testHarness.Output);
        testHarness.ProcessElement(Watermark.MaxWatermark, 1 - firstInput);
        testHarness.WaitForTaskCompletion();

        Assert.Equal([Watermark.MaxWatermark, new EndOfData(StopMode.Drain)], testHarness.Output);
    }

    [Fact]
    public void TestWatermarkMetrics()
    {
        var metrics = new TestTaskMetrics();
        var chain = new TestChain();
        chain.Main(
                SimpleOperatorFactory.Of(new CoStreamMap<string, int, string>(new IdentityMap())),
                StringSerializer.Instance,
                StringSerializer.Instance,
                IntSerializer.Instance)
            .Chain(new OneInputStreamTaskTest.WatermarkMetricOperator(), StringSerializer.Instance)
            .Send();
        using StreamTaskMailboxTestHarness<MapTask> testHarness =
            new StreamTaskTestHarnessBuilder(chain) { MetricGroup = metrics.Group }
                .AddInput(StringSerializer.Instance)
                .AddInput(IntSerializer.Instance)
                .Build(environment => new MapTask(environment));
        IMetric[] gauges =
        [
            metrics.Get(MetricNames.IoCurrentInputWatermark),
            metrics.Get(MetricNames.IoCurrentInputWatermark, "operator 0"),
            metrics.Get(MetricNames.IoCurrentOutputWatermark, "operator 0"),
            metrics.Get(MetricNames.IoCurrentInputWatermark, "operator 1"),
            metrics.Get(MetricNames.IoCurrentOutputWatermark, "operator 1"),
        ];
        // A metric must not be registered multiple times.
        Assert.Equal(5, gauges.Distinct(ReferenceEqualityComparer.Instance).Count());
        AssertWatermarks(long.MinValue, long.MinValue, long.MinValue, long.MinValue, long.MinValue);

        testHarness.ProcessElement(new Watermark(1L), 0);
        AssertWatermarks(long.MinValue, long.MinValue, long.MinValue, long.MinValue, long.MinValue);

        testHarness.ProcessElement(new Watermark(2L), 1);
        AssertWatermarks(1, 1, 1, 1, 2);

        testHarness.ProcessElement(new Watermark(3L), 0);
        AssertWatermarks(2, 2, 2, 2, 4);

        void AssertWatermarks(params long[] expected) =>
            Assert.Equal(expected, gauges.Select(gauge => ((IGauge<long>)gauge).GetValue()));
    }

    [Fact]
    public void TestClosingAllOperatorsOnChainProperly()
    {
        var chain = new TestChain();
        chain.Main(
                SimpleOperatorFactory.Of(new TestBoundedTwoInputOperator("Operator0")),
                StringSerializer.Instance,
                StringSerializer.Instance,
                StringSerializer.Instance)
            .Chain(new TestBoundedOneInputStreamOperator("Operator1"), StringSerializer.Instance)
            .Send();
        using StreamTaskMailboxTestHarness<StringTask> testHarness = CreateStringTask(chain);

        testHarness.ProcessElement(new StreamRecord<string>("Hello-1"), 0);
        testHarness.EndInput(0, emitEndOfData: true);
        testHarness.ProcessAll();
        testHarness.ProcessElement(new StreamRecord<string>("Hello-2"), 1);
        testHarness.EndInput(1, emitEndOfData: true);
        testHarness.WaitForTaskCompletion();
        testHarness.FinishProcessing();

        Assert.Equal(
            [
                "[Operator0-1]: Hello-1",
                "[Operator0-1]: End of input",
                "[Operator0-2]: Hello-2",
                "[Operator0-2]: End of input",
                "[Operator0]: Finish",
                "[Operator1]: End of input",
                "[Operator1]: Finish",
            ],
            TestHarnessUtil.GetRawElementsFromOutput<string>(testHarness.Output));
    }

    /// <summary>Tests the checkpoint related metrics are registered into
    /// <see cref="FlinkNet.Runtime.Metrics.Groups.TaskIOMetricGroup"/> correctly while generating the
    /// <see cref="TwoInputStreamTask{TIn1,TIn2,TOut}"/>.</summary>
    [Fact]
    public void TestCheckpointBarrierMetrics()
    {
        var metrics = new TestTaskMetrics();
        using StreamTaskMailboxTestHarness<MapTask> testHarness =
            new StreamTaskTestHarnessBuilder(CreateChain(new IdentityMap())) { MetricGroup = metrics.Group }
                .AddInput(StringSerializer.Instance)
                .AddInput(IntSerializer.Instance)
                .Build(environment => new MapTask(environment));

        Assert.Equal(0, metrics.GetGauge(MetricNames.CheckpointAlignmentTime));
        Assert.Equal(0, metrics.GetGauge(MetricNames.CheckpointStartDelayTime));
    }

    /// <summary>The CanEmitBatchOfRecords should always be false for
    /// <see cref="TwoInputStreamTask{TIn1,TIn2,TOut}"/>.</summary>
    [Fact]
    public void TestCanEmitBatchOfRecords()
    {
        var availabilityHelper = new AvailabilityHelper();
        using StreamTaskMailboxTestHarness<MapTask> testHarness =
            new StreamTaskTestHarnessBuilder(CreateChain(new IdentityMap()))
                .AddInput(StringSerializer.Instance)
                .AddInput(IntSerializer.Instance)
                .SetOutput(
                    0,
                    new OneInputStreamTaskTest.ResultPartitionWriterWithAvailabilityHelper(
                        availabilityHelper))
                .Build(environment => new MapTask(environment));
        Func<bool> canEmitBatchOfRecords = testHarness.Task.CanEmitBatchOfRecords;
        testHarness.ProcessAll();

        availabilityHelper.ResetAvailable();
        Assert.False(canEmitBatchOfRecords());

        // It should be false after the record writer is unavailable.
        availabilityHelper.ResetUnavailable();
        Assert.False(canEmitBatchOfRecords());

        // Restore record writer to available
        availabilityHelper.ResetAvailable();
        Assert.False(canEmitBatchOfRecords());

        // It should be false after adding a mail to the mailbox.
        testHarness.Task.MailboxProcessor.GetMainMailboxExecutor().Execute(() => { }, "mail");
        Assert.False(canEmitBatchOfRecords());

        testHarness.ProcessAll();
        Assert.False(canEmitBatchOfRecords());
    }

    [Fact]
    public void TestTaskSideOutputStatistics()
    {
        const int NumEvenRecords = 5;
        const int NumOddRecords = 3;
        var metrics = new TestTaskMetrics();
        var chain = new TestChain();
        chain.Main(
                SimpleOperatorFactory.Of(new PassThroughOperator<int>()),
                IntSerializer.Instance,
                IntSerializer.Instance,
                IntSerializer.Instance)
            .Chain(new OneInputStreamTaskTest.OddEvenOperator(), IntSerializer.Instance)
            .SendSideOutput(OneInputStreamTaskTest.OddEvenOperator.OddOutputTag)
            .SendSideOutput(OneInputStreamTaskTest.OddEvenOperator.OddOutputTag)
            .Send()
            .Chain(new OneInputStreamTaskTest.DuplicatingOperator<int>(), IntSerializer.Instance)
            .Send();
        using StreamTaskMailboxTestHarness<TwoInputStreamTask<int, int, int>> testHarness =
            new StreamTaskTestHarnessBuilder(chain) { MetricGroup = metrics.Group }
                .AddInput(IntSerializer.Instance)
                .AddInput(IntSerializer.Instance)
                .Build(environment => new TwoInputStreamTask<int, int, int>(environment));

        for (int x = 0; x < NumEvenRecords; x++)
        {
            testHarness.ProcessElement(new StreamRecord<int>(2 * x), x % 2);
        }

        for (int x = 0; x < NumOddRecords; x++)
        {
            testHarness.ProcessElement(new StreamRecord<int>(2 * x + 1), x % 2);
        }

        const int OddEvenOperatorOutputsWithOddTag = NumOddRecords;
        const int OddEvenOperatorOutputsWithoutTag = NumOddRecords + NumEvenRecords;
        const int DuplicatingOperatorOutput = (NumOddRecords + NumEvenRecords) * 2;
        Assert.Equal(
            NumOddRecords + NumEvenRecords, metrics.Group.IOMetricGroup.NumRecordsInCounter.Count);
        Assert.Equal(
            OddEvenOperatorOutputsWithOddTag + OddEvenOperatorOutputsWithoutTag + DuplicatingOperatorOutput,
            metrics.Group.IOMetricGroup.NumRecordsOutCounter.Count);
    }

    // ------------------------------------------------------------------------
    //  Not in Java
    // ------------------------------------------------------------------------

    /// <summary>Everything that arrives gets to the input of the operator to which it belongs, even if an
    /// input of the operator reads several inputs of the task.</summary>
    [Fact]
    public void TestElementsReachTheirInput()
    {
        var calls = new SharedReference<List<string>>([]);
        var chain = new TestChain();
        chain.Main(
                SimpleOperatorFactory.Of(new RecordingOperator(calls)),
                StringSerializer.Instance,
                StringSerializer.Instance,
                IntSerializer.Instance)
            .Send();
        using StreamTaskMailboxTestHarness<MapTask> testHarness = new StreamTaskTestHarnessBuilder(chain)
            .AddInput(IntSerializer.Instance, typeNumber: 2)
            .AddInput(StringSerializer.Instance, typeNumber: 1)
            .AddInput(IntSerializer.Instance, typeNumber: 2)
            .Build(environment => new MapTask(environment));
        var latencyMarker = new LatencyMarker(5, new OperatorID(1, 2), 0);
        RecordAttributes attributes = new RecordAttributesBuilder([]).SetBacklog(true).Build();

        testHarness.ProcessElement(new StreamRecord<int>(1), 0);
        testHarness.ProcessElement(new StreamRecord<string>("two"), 1);
        testHarness.ProcessElement(new StreamRecord<int>(3), 2);
        testHarness.ProcessElement(latencyMarker, 1);
        testHarness.ProcessElement(latencyMarker, 2);
        testHarness.ProcessElement(attributes, 1);
        testHarness.ProcessElement(attributes, 0);
        testHarness.ProcessElement(attributes, 2);
        testHarness.ProcessElement(new Watermark(4), 1);
        testHarness.ProcessElement(new Watermark(6), 0);
        testHarness.ProcessElement(new Watermark(5), 2);
        testHarness.ProcessElement(WatermarkStatus.Idle, 0);
        testHarness.ProcessElement(WatermarkStatus.Idle, 1);
        testHarness.ProcessElement(WatermarkStatus.Idle, 2);
        testHarness.EndInput(1, emitEndOfData: true);
        testHarness.ProcessAll();
        testHarness.EndInput(0, emitEndOfData: true);
        testHarness.ProcessAll();
        Assert.DoesNotContain("2: end", calls.Value);
        testHarness.EndInput(2, emitEndOfData: true);
        testHarness.ProcessAll();

        Assert.Equal(
            [
                "2: 1",
                "1: two",
                "2: 3",
                $"1: {latencyMarker}",
                $"2: {latencyMarker}",
                $"1: {attributes}",
                // these need the attributes of both gates
                $"2: {attributes}",
                $"1: {new Watermark(4)}",
                $"2: {new Watermark(5)}",
                $"1: {WatermarkStatus.Idle}",
                // an input passes on its highest watermark before it becomes idle
                $"2: {new Watermark(6)}",
                $"2: {WatermarkStatus.Idle}",
                "1: end",
                "2: end",
            ],
            calls.Value);
    }

    [Fact]
    public void TestInvalidInputNumber()
    {
        using StreamTaskMailboxTestHarness<MapTask> testHarness =
            new StreamTaskTestHarnessBuilder(CreateChain(new IdentityMap()))
                .AddInput(StringSerializer.Instance)
                .AddInput(IntSerializer.Instance, typeNumber: 3)
                .BuildUnrestored(environment => new MapTask(environment));

        var exception = Assert.Throws<FlinkRuntimeException>(testHarness.Task.Restore);
        Assert.Equal("Invalid input type number: 3", exception.Message);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    public void TestSortedInputIsNotSupported(int sortedInput)
    {
        using StreamTaskMailboxTestHarness<MapTask> testHarness =
            new StreamTaskTestHarnessBuilder(CreateChain(new IdentityMap()))
            {
                Configure = config => config.SetInputs(
                    new StreamConfig.NetworkInputConfig(StringSerializer.Instance, 0, GetRequirement(0)),
                    new StreamConfig.NetworkInputConfig(IntSerializer.Instance, 1, GetRequirement(1))),
            }
            .AddInput(StringSerializer.Instance)
            .AddInput(IntSerializer.Instance)
            .BuildUnrestored(environment => new MapTask(environment));

        var exception = Assert.Throws<NotSupportedException>(testHarness.Task.Restore);
        Assert.Equal("The inputs of a task can't be sorted yet.", exception.Message);

        StreamConfig.InputRequirement GetRequirement(int input) =>
            input == sortedInput
                ? StreamConfig.InputRequirement.Sorted
                : StreamConfig.InputRequirement.PassThrough;
    }

    /// <summary>A task whose operators have already finished only has to pass on the end of event
    /// time.</summary>
    [Fact]
    public void TestOtherWatermarkIfFinishedOnRestore()
    {
        using StreamTaskMailboxTestHarness<StringTask> testHarness = CreateFinishedOnRestore();

        var exception = Assert.Throws<InvalidOperationException>(
            () => testHarness.ProcessElement(new Watermark(1), 1));
        Assert.Contains(
            "We should not receive any watermarks [Watermark @ 1] other than the MAX_WATERMARK",
            exception.Message);
        Assert.Empty(testHarness.Output);
    }

    // ------------------------------------------------------------------------
    //  Utility functions and classes
    // ------------------------------------------------------------------------

    private static CheckpointBarrier Barrier(long checkpointId) =>
        new(checkpointId, checkpointId, CheckpointOptions.ForCheckpointWithDefaultLocation());

    private static TestChain CreateChain(ICoMapFunction<string, int, string> mapper)
    {
        var chain = new TestChain();
        chain.Main(
                SimpleOperatorFactory.Of(new CoStreamMap<string, int, string>(mapper)),
                StringSerializer.Instance,
                StringSerializer.Instance,
                IntSerializer.Instance)
            .Send();
        return chain;
    }

    /// <summary>Creates a task whose inputs have two channels each.</summary>
    /// <param name="withCheckpoints">Whether checkpoints are enabled, so that the task aligns their
    /// barriers.</param>
    private static StreamTaskMailboxTestHarness<MapTask> CreateWithTwoChannels(bool withCheckpoints)
    {
        var jobConfiguration = new Configuration();
        if (withCheckpoints)
        {
            jobConfiguration.Set(CheckpointingOptions.CheckpointingInterval, TimeSpan.FromSeconds(1));
        }

        return new StreamTaskTestHarnessBuilder(CreateChain(new IdentityMap()))
            {
                JobConfiguration = jobConfiguration,
                CollectNetworkEvents = true,
            }
            .AddInput(StringSerializer.Instance, numChannels: 2)
            .AddInput(IntSerializer.Instance, numChannels: 2)
            .Build(environment => new MapTask(environment));
    }

    private static StreamTaskMailboxTestHarness<StringTask> CreateStringTask(
        TestChain chain, TestTaskMetrics? metrics = null) =>
        new StreamTaskTestHarnessBuilder(chain) { MetricGroup = (metrics ?? new TestTaskMetrics()).Group }
            .AddInput(StringSerializer.Instance)
            .AddInput(StringSerializer.Instance)
            .Build(environment => new StringTask(environment));

    /// <summary>Creates a task whose operators were already finished in the checkpoint from which it
    /// starts.</summary>
    private static StreamTaskMailboxTestHarness<StringTask> CreateFinishedOnRestore()
    {
        var jobConfiguration = new Configuration();
        jobConfiguration.Set(CheckpointingOptions.CheckpointingInterval, TimeSpan.FromSeconds(1));
        var chain = new TestChain();
        chain.Main(
                SimpleOperatorFactory.Of<string>(new TestFinishedOnRestoreStreamOperator()),
                StringSerializer.Instance,
                StringSerializer.Instance,
                StringSerializer.Instance)
            .Send();
        return new StreamTaskTestHarnessBuilder(chain)
            {
                JobConfiguration = jobConfiguration,
                CollectNetworkEvents = true,
                TaskStateManager = new TestTaskStateManager(
                    new JobManagerTaskRestore(1, TaskStateSnapshot.FinishedOnRestore)),
            }
            .AddInput(StringSerializer.Instance)
            .AddInput(StringSerializer.Instance)
            .Build(environment => new StringTask(environment));
    }

    private sealed class DuplicatingOperator
        : AbstractStreamOperator<string>, ITwoInputStreamOperator<string, string, string>, IInputSelectable
    {
        public void ProcessElement1(StreamRecord<string> element) => EmitTwice(element);

        public void ProcessElement2(StreamRecord<string> element) => EmitTwice(element);

        public InputSelection NextSelection() => InputSelection.All;

        private void EmitTwice(StreamRecord<string> element)
        {
            Output.Collect(element);
            Output.Collect(element);
        }
    }

    private sealed class PassThroughOperator<T> : AbstractStreamOperator<T>, ITwoInputStreamOperator<T, T, T>
    {
        public void ProcessElement1(StreamRecord<T> element) => Output.Collect(element);

        public void ProcessElement2(StreamRecord<T> element) => Output.Collect(element);
    }

    private sealed class OpenCloseMapFunction(SharedReference<LifeCycleChecker> checker)
        : AbstractRichFunction, ICoMapFunction<string, int, string>
    {
        private readonly IdentityMap _mapper = new();

        public override void Open(IOpenContext openContext)
        {
            base.Open(openContext);
            checker.Value.Open();
        }

        public string Map1(string value)
        {
            checker.Value.Use();
            return _mapper.Map1(value);
        }

        public string Map2(int value)
        {
            checker.Value.Use();
            return _mapper.Map2(value);
        }

        public override void Close()
        {
            checker.Value.Close();
            base.Close();
        }
    }

    private sealed class IdentityMap : ICoMapFunction<string, int, string>
    {
        public string Map1(string value) => value;

        public string Map2(int value) => value.ToString(System.Globalization.CultureInfo.InvariantCulture);
    }

    /// <summary>Records what each of its inputs gets.</summary>
    private sealed class RecordingOperator(SharedReference<List<string>> calls)
        : AbstractStreamOperator<string>, ITwoInputStreamOperator<string, int, string>, IBoundedMultiInput
    {
        public void ProcessElement1(StreamRecord<string> element) => calls.Value.Add($"1: {element.Value}");

        public void ProcessElement2(StreamRecord<int> element) => calls.Value.Add($"2: {element.Value}");

        public override void ProcessWatermark1(Watermark mark) => calls.Value.Add($"1: {mark}");

        public override void ProcessWatermark2(Watermark mark) => calls.Value.Add($"2: {mark}");

        public override void ProcessLatencyMarker1(LatencyMarker latencyMarker) =>
            calls.Value.Add($"1: {latencyMarker}");

        public override void ProcessLatencyMarker2(LatencyMarker latencyMarker) =>
            calls.Value.Add($"2: {latencyMarker}");

        // the base class doesn't let others override these
        void ITwoInputStreamOperator<string, int, string>.ProcessWatermarkStatus1(WatermarkStatus status) =>
            calls.Value.Add($"1: {status}");

        void ITwoInputStreamOperator<string, int, string>.ProcessWatermarkStatus2(WatermarkStatus status) =>
            calls.Value.Add($"2: {status}");

        public override void ProcessRecordAttributes1(RecordAttributes recordAttributes) =>
            calls.Value.Add($"1: {recordAttributes}");

        public override void ProcessRecordAttributes2(RecordAttributes recordAttributes) =>
            calls.Value.Add($"2: {recordAttributes}");

        public override void ProcessWatermark1(WatermarkEvent watermark) =>
            calls.Value.Add($"1: {watermark}");

        public override void ProcessWatermark2(WatermarkEvent watermark) =>
            calls.Value.Add($"2: {watermark}");

        public void EndInput(int inputId) => calls.Value.Add($"{inputId}: end");
    }
}
