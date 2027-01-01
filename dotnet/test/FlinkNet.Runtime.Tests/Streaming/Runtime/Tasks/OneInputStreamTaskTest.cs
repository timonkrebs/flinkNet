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
using FlinkNet.Api.Common.State;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Api.Functions;
using FlinkNet.Configuration;
using FlinkNet.Metrics;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Io;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.Metrics;
using FlinkNet.Runtime.State;
using FlinkNet.Streaming.Api.Graph;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Api.Watermarks;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Streaming.Runtime.Tasks;
using FlinkNet.Streaming.Runtime.WatermarkStatuses;
using FlinkNet.Tests.Runtime.Io.Network.Partition;
using FlinkNet.Tests.Streaming.Util;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Streaming.Runtime.Tasks;

using Configuration = FlinkNet.Configuration.Configuration;
using StringTask = OneInputStreamTask<string, string>;

/// <summary>
/// Tests for <see cref="OneInputStreamTask{TIn,TOut}"/>.
///
/// <para>Note: We only use a <see cref="StreamMap{TIn,TOut}"/> operator here. We also test the individual
/// operators but Map is used as a representative to test OneInputStreamTask, since OneInputStreamTask is used
/// for all OneInputStreamOperators.</para>
/// </summary>
public class OneInputStreamTaskTest
{
    private static readonly ListStateDescriptor<int> TestDescriptor = new("test", IntSerializer.Instance);

    /// <summary>
    /// This test verifies that open() and close() are correctly called. This test also verifies that
    /// timestamps of emitted elements are correct. <see cref="StreamMap{TIn,TOut}"/> assigns the input
    /// timestamp to emitted elements.
    /// </summary>
    [Fact]
    public async Task TestOpenCloseAndTimestamps()
    {
        var checker = new SharedReference<LifeCycleChecker>(new LifeCycleChecker());
        RunningTask<StringTask> testHarness =
            CreateBuilder(new StreamMap<string, string>(new OpenCloseMapFunction(checker)))
                .AddInput(StringSerializer.Instance)
                .Run(environment => new StringTask(environment));
        testHarness.WaitUntilRunning();
        object[] expectedOutput = [new StreamRecord<string>("Hello", 1), new StreamRecord<string>("Ciao", 2)];

        testHarness.InputGates[0].SendElement(new StreamRecord<string>("Hello", 1), 0);
        testHarness.InputGates[0].SendElement(new StreamRecord<string>("Ciao", 2), 0);
        testHarness.WaitForInputProcessing();
        Assert.Equal(expectedOutput, testHarness.Output);
        Assert.False(checker.Value.CloseCalled);

        testHarness.EndInput();
        await testHarness.Completion.OrTimeout();
        Assert.True(checker.Value.CloseCalled, "RichFunction methods where not called.");
        Assert.Equal(expectedOutput, testHarness.Output);
    }

    /// <summary>This test verifies that watermarks and watermark statuses are correctly forwarded. This also
    /// checks whether watermarks are forwarded only when we have received watermarks from all inputs. The
    /// forwarded watermark must be the minimum of the watermarks of all active inputs.</summary>
    [Fact]
    public void TestWatermarkAndWatermarkStatusForwarding()
    {
        using StreamTaskMailboxTestHarness<StringTask> testHarness = CreateWithTwoGates(IdentityMap());
        List<object> expectedOutput = [];

        testHarness.ProcessElement(new Watermark(0), 0, 0);
        testHarness.ProcessElement(new Watermark(0), 0, 1);
        testHarness.ProcessElement(new Watermark(0), 1, 0);
        // now the output should still be empty
        Assert.Equal(expectedOutput, testHarness.Output);

        testHarness.ProcessElement(new Watermark(0), 1, 1);
        // now the watermark should have propagated, Map simply forward Watermarks
        expectedOutput.Add(new Watermark(0));
        Assert.Equal(expectedOutput, testHarness.Output);

        // contrary to checkpoint barriers these elements are not blocked by watermarks
        testHarness.ProcessElement(new StreamRecord<string>("Hello", 0));
        testHarness.ProcessElement(new StreamRecord<string>("Ciao", 0));
        expectedOutput.Add(new StreamRecord<string>("Hello", 0));
        expectedOutput.Add(new StreamRecord<string>("Ciao", 0));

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
        Assert.Equal([.. expectedOutput, new EndOfData(StopMode.Drain)], testHarness.Output);
    }

    /// <summary>
    /// This test verifies that watermarks are not forwarded when the task is idle. It also verifies that when
    /// task is idle, watermarks generated in the middle of chains are also blocked and never forwarded.
    ///
    /// <para>The tested chain will be: (HEAD: normal operator) --> (watermark generating operator) -->
    /// (normal operator). The operators will throw an exception and fail the test if either of them were
    /// forwarded watermarks when the task is idle.</para>
    /// </summary>
    [Fact]
    public void TestWatermarksNotForwardedWithinChainWhenIdle()
    {
        const string ExpectWatermarks = TriggerableFailOnWatermarkTestOperator.ExpectWatermarksMarker;
        const string NoWatermarks = TriggerableFailOnWatermarkTestOperator.NoWatermarksMarker;
        var chain = new TestChain();
        chain.Main(new TriggerableFailOnWatermarkTestOperator(), StringSerializer.Instance)
            .Chain(new WatermarkGeneratingTestOperator(), StringSerializer.Instance)
            .Chain(new TriggerableFailOnWatermarkTestOperator(), StringSerializer.Instance)
            .Send();
        using StreamTaskMailboxTestHarness<StringTask> testHarness = Create(chain);

        // the task starts as active, so all generated watermarks should be forwarded
        testHarness.ProcessElement(new StreamRecord<string>(ExpectWatermarks));
        testHarness.ProcessElement(new StreamRecord<string>("10"));
        // this watermark will be forwarded since the task is currently active, but should not be in the final
        // output because it should be blocked by the watermark generator in the chain
        testHarness.ProcessElement(new Watermark(15));
        testHarness.ProcessElement(new StreamRecord<string>("20"));
        testHarness.ProcessElement(new StreamRecord<string>("30"));
        List<object> expectedOutput =
        [
            new StreamRecord<string>(ExpectWatermarks),
            new StreamRecord<string>("10"),
            new Watermark(10),
            new StreamRecord<string>("20"),
            new Watermark(20),
            new StreamRecord<string>("30"),
            new Watermark(30),
        ];
        Assert.Equal(expectedOutput, testHarness.Output);

        // now, toggle the task to be idle, and let the watermark generator produce some watermarks
        testHarness.ProcessElement(WatermarkStatus.Idle);
        // after this, the operators will throw an exception if they are forwarded watermarks anywhere in the
        // chain
        testHarness.ProcessElement(new StreamRecord<string>(NoWatermarks));

        // NOTE: normally, tasks will not have records to process while idle; we're doing this here only to
        // mimic watermark generating in operators
        testHarness.ProcessElement(new StreamRecord<string>("40"));
        testHarness.ProcessElement(new StreamRecord<string>("50"));
        testHarness.ProcessElement(new StreamRecord<string>("60"));
        // the test will fail if any of the operators were forwarded this
        testHarness.ProcessElement(new Watermark(65));

        // the 40 - 60 watermarks should not be forwarded, only the watermark status toggle element and
        // records
        expectedOutput.AddRange(
        [
            WatermarkStatus.Idle,
            new StreamRecord<string>(NoWatermarks),
            new StreamRecord<string>("40"),
            new StreamRecord<string>("50"),
            new StreamRecord<string>("60"),
        ]);
        Assert.Equal(expectedOutput, testHarness.Output);

        // re-toggle the task to be active and see if new watermarks are correctly forwarded again
        testHarness.ProcessElement(WatermarkStatus.Active);
        testHarness.ProcessElement(new StreamRecord<string>(ExpectWatermarks));
        testHarness.ProcessElement(new StreamRecord<string>("70"));
        testHarness.ProcessElement(new StreamRecord<string>("80"));
        testHarness.ProcessElement(new StreamRecord<string>("90"));
        expectedOutput.AddRange(
        [
            WatermarkStatus.Active,
            new StreamRecord<string>(ExpectWatermarks),
            new StreamRecord<string>("70"),
            new Watermark(70),
            new StreamRecord<string>("80"),
            new Watermark(80),
            new StreamRecord<string>("90"),
            new Watermark(90),
        ]);
        Assert.Equal(expectedOutput, testHarness.Output);

        testHarness.WaitForTaskCompletion();
        testHarness.FinishProcessing();
        Assert.Equal(expectedOutput, testHarness.Output);
    }

    /// <summary>This test verifies that checkpoint barriers are correctly forwarded. In Java, it does not
    /// test that the task holds back the records after a barrier.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void TestCheckpointBarriers(bool exactlyOnce)
    {
        CheckpointBarrier barrier = new(
            0,
            0,
            exactlyOnce
                ? CheckpointOptions.ForCheckpointWithDefaultLocation()
                : CheckpointOptions.NotExactlyOnce(
                    CheckpointType.Checkpoint, CheckpointStorageLocationReference.Default));
        using StreamTaskMailboxTestHarness<StringTask> testHarness =
            CreateWithTwoGates(IdentityMap(), withCheckpoints: exactlyOnce);

        testHarness.ProcessEvent(barrier, 0, 0);

        // These elements should be forwarded, since we did not yet receive a checkpoint barrier on that
        // input, only add to same input, otherwise we would not know the ordering of the output since the
        // Task might read the inputs in any order
        testHarness.ProcessElement(new StreamRecord<string>("Hello-1-1", 0), 1, 1);
        testHarness.ProcessElement(new StreamRecord<string>("Ciao-1-1", 0), 1, 1);
        List<object> expectedOutput =
            [new StreamRecord<string>("Hello-1-1", 0), new StreamRecord<string>("Ciao-1-1", 0)];

        // This element comes after the barrier, and has to wait for the others.
        testHarness.ProcessElement(new StreamRecord<string>("Hello-0-0", 0), 0, 0);
        expectedOutput.AddRange(exactlyOnce ? [] : [new StreamRecord<string>("Hello-0-0", 0)]);
        // we should not yet see the barrier, only the two elements from non-blocked input
        Assert.Equal(expectedOutput, testHarness.Output);

        testHarness.ProcessEvent(barrier, 0, 1);
        testHarness.ProcessEvent(barrier, 1, 0);
        testHarness.ProcessEvent(barrier, 1, 1);

        // now we should see the barrier
        expectedOutput.Add(barrier);
        expectedOutput.AddRange(exactlyOnce ? [new StreamRecord<string>("Hello-0-0", 0)] : []);
        Assert.Equal(expectedOutput, testHarness.Output);

        testHarness.WaitForTaskCompletion();
        Assert.Equal([.. expectedOutput, new EndOfData(StopMode.Drain)], testHarness.Output);
    }

    /// <summary>This test verifies that checkpoint barriers and barrier buffers work correctly with
    /// concurrent checkpoint barriers where one checkpoint is "overtaking" another checkpoint, i.e. some
    /// inputs receive barriers from an earlier checkpoint, thereby blocking, then all inputs receive barriers
    /// from a later checkpoint.</summary>
    [Fact]
    public void TestOvertakingCheckpointBarriers()
    {
        using StreamTaskMailboxTestHarness<StringTask> testHarness =
            CreateWithTwoGates(IdentityMap(), withCheckpoints: true);

        testHarness.ProcessEvent(Barrier(0), 0, 0);

        // These elements should be forwarded, since we did not yet receive a checkpoint barrier on that
        // input, only add to same input, otherwise we would not know the ordering of the output since the
        // Task might read the inputs in any order
        testHarness.ProcessElement(new StreamRecord<string>("Hello-1-1", 0), 1, 1);
        testHarness.ProcessElement(new StreamRecord<string>("Ciao-1-1", 0), 1, 1);
        List<object> expectedOutput =
            [new StreamRecord<string>("Hello-1-1", 0), new StreamRecord<string>("Ciao-1-1", 0)];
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
        (long declined, CheckpointException cause) =
            Assert.Single(testHarness.Environment.DeclinedCheckpoints);
        Assert.Equal(0, declined);
        Assert.Equal(CheckpointFailureReason.CheckpointDeclinedSubsumed, cause.CheckpointFailureReason);

        // Then give the earlier barrier, these should be ignored
        testHarness.ProcessEvent(Barrier(0), 0, 1);
        testHarness.ProcessEvent(Barrier(0), 1, 0);
        testHarness.ProcessEvent(Barrier(0), 1, 1);
        testHarness.WaitForTaskCompletion();
        Assert.Equal([.. expectedOutput, new EndOfData(StopMode.Drain)], testHarness.Output);
    }

    /// <summary>Tests that the stream operator can snapshot and restore the operator state of chained
    /// operators.</summary>
    [Fact]
    public async Task TestSnapshottingAndRestoring()
    {
        const long CheckpointId = 1L;
        const int NumberChainedTasks = 11;
        OperatorID[] operatorIds =
            [.. Enumerable.Range(0, NumberChainedTasks).Select(i => new OperatorID(0, i))];
        var restoredElements = new SharedReference<List<int[]?>>([]);

        RunningTask<StringTask> testHarness = CreateBuilder(TestingOperators())
            .AddInput(StringSerializer.Instance)
            .Run(environment => new StringTask(environment));
        testHarness.WaitUntilRunning();
        // since no state was set, there shouldn't be restore calls
        Assert.Equal(Enumerable.Repeat<int[]?>(null, NumberChainedTasks), restoredElements.Value);
        restoredElements.Value.Clear();

        Assert.True(
            await testHarness.Task.TriggerCheckpointAsync(
                    new CheckpointMetaData(CheckpointId, 1),
                    CheckpointOptions.ForCheckpointWithDefaultLocation())
                .OrTimeout());
        await testHarness.TaskStateManager.FirstReport.OrTimeout();
        Assert.Equal(CheckpointId, testHarness.TaskStateManager.ReportedCheckpointId);
        testHarness.EndInput();
        await testHarness.Completion.OrTimeout();

        TaskStateSnapshot state = testHarness.TaskStateManager.LastReport.AcknowledgedState!;
        Assert.Equal(
            operatorIds.ToHashSet(), state.SubtaskStateMappings.Select(entry => entry.Key).ToHashSet());
        var restoredState = new JobManagerTaskRestore(CheckpointId, state);
        RunningTask<StringTask> restoredTaskHarness =
            CreateBuilder(TestingOperators(), new TestTaskStateManager(restoredState))
                .AddInput(StringSerializer.Instance)
                .Run(environment => new StringTask(environment));
        restoredTaskHarness.EndInput();
        await restoredTaskHarness.Completion.OrTimeout();

        // restore of every chained operator should have been called
        Assert.Equal(Enumerable.Repeat<int[]?>([42, 4711], NumberChainedTasks), restoredElements.Value);

        TestChain TestingOperators()
        {
            var chain = new TestChain();
            TestChain.Operator<string> last = chain.Main(
                SimpleOperatorFactory.Of(new TestingStreamOperator(restoredElements)),
                StringSerializer.Instance,
                operatorIds[0],
                StringSerializer.Instance);
            last.With(config =>
            {
                config.SetStatePartitioner(0, new IdentityKeySelector());
                config.SetStateKeySerializer(StringSerializer.Instance);
            });
            foreach (OperatorID operatorId in operatorIds.Skip(1))
            {
                last = last.Chain(
                    new TestingStreamOperator(restoredElements), StringSerializer.Instance, operatorId);
            }

            last.Send();
            return chain;
        }
    }

    [Fact]
    public void TestQuiesceTimerServiceAfterOpClose()
    {
        var isAliveInFinish = new SharedReference<List<bool>>([]);
        using StreamTaskMailboxTestHarness<StringTask> testHarness =
            CreateWithTwoGates(new TestOperator(isAliveInFinish));
        var timeService = Assert.IsType<SystemProcessingTimeService>(testHarness.Task.TimerService);

        // verify that the timer service is running
        Assert.True(timeService.IsAlive);

        testHarness.WaitForTaskCompletion();
        // verify that the timer service is still running
        Assert.Equal([true], isAliveInFinish.Value);
        Assert.True(timeService.IsAlive);

        testHarness.FinishProcessing();
        Assert.True(timeService.IsTerminated);
    }

    [Fact]
    public void TestClosingAllOperatorsOnChainProperly()
    {
        var chain = new TestChain();
        chain.Main(new TestBoundedOneInputStreamOperator("Operator0"), StringSerializer.Instance)
            .Chain(new TestBoundedOneInputStreamOperator("Operator1"), StringSerializer.Instance)
            .Send();
        using StreamTaskMailboxTestHarness<StringTask> testHarness = Create(chain);

        testHarness.ProcessElement(new StreamRecord<string>("Hello"));
        testHarness.WaitForTaskCompletion();
        testHarness.FinishProcessing();

        Assert.Equal(
            [
                "Hello",
                "[Operator0]: End of input",
                "[Operator0]: Finish",
                "[Operator1]: End of input",
                "[Operator1]: Finish",
            ],
            TestHarnessUtil.GetRawElementsFromOutput<string>(testHarness.Output));
    }

    [Fact]
    public void TestOperatorMetricReuse()
    {
        const int NumRecords = 5;
        var metrics = new TestTaskMetrics();
        var chain = new TestChain();
        chain.Main(new DuplicatingOperator<string>(), StringSerializer.Instance)
            .Chain(new DuplicatingOperator<string>(), StringSerializer.Instance)
            .Chain(new DuplicatingOperator<string>(), StringSerializer.Instance)
            .Send();
        using StreamTaskMailboxTestHarness<StringTask> testHarness = Create(chain, metrics);

        for (int x = 0; x < NumRecords; x++)
        {
            testHarness.ProcessElement(new StreamRecord<string>("hello"));
        }

        Assert.Equal(NumRecords, metrics.Group.IOMetricGroup.NumRecordsInCounter.Count);
        Assert.Equal(NumRecords * 2 * 2 * 2, metrics.Group.IOMetricGroup.NumRecordsOutCounter.Count);
        // Not in Java: the counters of the operators
        AssertNumRecords("operator 0", NumRecords, NumRecords * 2);
        AssertNumRecords("operator 1", NumRecords * 2, NumRecords * 2 * 2);
        AssertNumRecords("operator 2", NumRecords * 2 * 2, NumRecords * 2 * 2 * 2);

        void AssertNumRecords(string @operator, int numRecordsIn, int numRecordsOut)
        {
            Assert.Equal(numRecordsIn, metrics.GetCounter(MetricNames.IoNumRecordsIn, @operator));
            Assert.Equal(numRecordsOut, metrics.GetCounter(MetricNames.IoNumRecordsOut, @operator));
        }
    }

    [Fact]
    public void TestWatermarkMetrics()
    {
        var metrics = new TestTaskMetrics();
        var chain = new TestChain();
        chain.Main(new WatermarkMetricOperator(), StringSerializer.Instance)
            .Chain(new WatermarkMetricOperator(), StringSerializer.Instance)
            .Send();
        using StreamTaskMailboxTestHarness<StringTask> testHarness = Create(chain, metrics);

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

        testHarness.ProcessElement(new Watermark(1L));
        AssertWatermarks(1, 1, 2, 2, 4);

        testHarness.ProcessElement(new Watermark(2L));
        AssertWatermarks(2, 2, 4, 4, 8);

        void AssertWatermarks(params long[] expected) =>
            Assert.Equal(expected, gauges.Select(gauge => ((IGauge<long>)gauge).GetValue()));
    }

    /// <summary>Tests the checkpoint related metrics are registered into
    /// <see cref="FlinkNet.Runtime.Metrics.Groups.TaskIOMetricGroup"/> correctly while generating the
    /// <see cref="OneInputStreamTask{TIn,TOut}"/>.</summary>
    [Fact]
    public void TestCheckpointBarrierMetrics()
    {
        var metrics = new TestTaskMetrics();
        var chain = new TestChain();
        chain.Main(IdentityMap(), StringSerializer.Instance).Send();
        using StreamTaskMailboxTestHarness<StringTask> testHarness = Create(chain, metrics);

        Assert.Equal(0, metrics.GetGauge(MetricNames.CheckpointAlignmentTime));
        Assert.Equal(0, metrics.GetGauge(MetricNames.CheckpointStartDelayTime));
    }

    [Fact]
    public void TestCanEmitBatchOfRecords()
    {
        var availabilityHelper = new AvailabilityHelper();
        var chain = new TestChain();
        chain.Main(IdentityMap(), StringSerializer.Instance).Send();
        using StreamTaskMailboxTestHarness<StringTask> testHarness = new StreamTaskTestHarnessBuilder(chain)
            .AddInput(StringSerializer.Instance)
            .SetOutput(0, new ResultPartitionWriterWithAvailabilityHelper(availabilityHelper))
            .Build(environment => new StringTask(environment));
        Func<bool> canEmitBatchOfRecords = testHarness.Task.CanEmitBatchOfRecords;
        testHarness.ProcessAll();

        availabilityHelper.ResetAvailable();
        Assert.True(canEmitBatchOfRecords());

        // It should be false after the record writer is unavailable.
        availabilityHelper.ResetUnavailable();
        Assert.False(canEmitBatchOfRecords());

        // Restore record writer to available
        availabilityHelper.ResetAvailable();
        Assert.True(canEmitBatchOfRecords());

        // It should be false after adding a mail to the mailbox.
        testHarness.Task.MailboxProcessor.GetMainMailboxExecutor().Execute(() => { }, "mail");
        Assert.False(canEmitBatchOfRecords());

        testHarness.ProcessAll();
        Assert.True(canEmitBatchOfRecords());
    }

    [Fact]
    public void TestTaskSideOutputStatistics()
    {
        const int NumEvenRecords = 5;
        const int NumOddRecords = 3;
        var metrics = new TestTaskMetrics();
        var chain = new TestChain();
        chain.Main(new PassThroughOperator<int>(), IntSerializer.Instance)
            .Chain(new OddEvenOperator(), IntSerializer.Instance)
            .SendSideOutput(OddEvenOperator.OddOutputTag)
            .SendSideOutput(OddEvenOperator.OddOutputTag)
            .Send()
            .Chain(new DuplicatingOperator<int>(), IntSerializer.Instance)
            .Send();
        using StreamTaskMailboxTestHarness<OneInputStreamTask<int, int>> testHarness =
            new StreamTaskTestHarnessBuilder(chain) { MetricGroup = metrics.Group }
                .AddInput(IntSerializer.Instance)
                .Build(environment => new OneInputStreamTask<int, int>(environment));

        for (int x = 0; x < NumEvenRecords; x++)
        {
            testHarness.ProcessElement(new StreamRecord<int>(2 * x));
        }

        for (int x = 0; x < NumOddRecords; x++)
        {
            testHarness.ProcessElement(new StreamRecord<int>(2 * x + 1));
        }

        const int OddEvenOperatorOutputsWithOddTag = NumOddRecords;
        const int OddEvenOperatorOutputsWithoutTag = NumOddRecords + NumEvenRecords;
        const int DuplicatingOperatorOutput = (NumOddRecords + NumEvenRecords) * 2;
        Assert.Equal(
            NumOddRecords + NumEvenRecords, metrics.Group.IOMetricGroup.NumRecordsInCounter.Count);
        Assert.Equal(
            OddEvenOperatorOutputsWithOddTag + OddEvenOperatorOutputsWithoutTag + DuplicatingOperatorOutput,
            metrics.Group.IOMetricGroup.NumRecordsOutCounter.Count);
        // Not in Java: what the outputs get
        Assert.Equal(
            [
                OddEvenOperatorOutputsWithOddTag,
                OddEvenOperatorOutputsWithOddTag,
                OddEvenOperatorOutputsWithoutTag,
                DuplicatingOperatorOutput,
            ],
            testHarness.Outputs.Select(output => output.Count));
    }

    // ------------------------------------------------------------------------
    //  Not in Java
    // ------------------------------------------------------------------------

    /// <summary>A task without an input can still get mails and events.</summary>
    [Fact]
    public void TestTaskWithoutInput()
    {
        var chain = new TestChain();
        chain.Main(IdentityMap(), StringSerializer.Instance).Send();
        using StreamTaskMailboxTestHarness<StringTask> testHarness = new StreamTaskTestHarnessBuilder(chain)
            .BuildUnrestored(environment => new StringTask(environment));
        testHarness.Task.Restore();

        Assert.Null(testHarness.Task.InputProcessor);
        Assert.True(testHarness.Task.IsRunning);
    }

    [Fact]
    public void TestLatencyMarkersAndAttributesAreForwarded()
    {
        var chain = new TestChain();
        chain.Main(IdentityMap(), StringSerializer.Instance).Send();
        using StreamTaskMailboxTestHarness<StringTask> testHarness = new StreamTaskTestHarnessBuilder(chain)
            .AddInput(StringSerializer.Instance)
            .Build(environment => new StringTask(environment));
        StreamElement[] elements =
        [
            new LatencyMarker(5, new OperatorID(1, 2), 0),
            new RecordAttributesBuilder([]).SetBacklog(true).Build(),
        ];

        foreach (StreamElement element in elements)
        {
            testHarness.ProcessElement(element);
        }

        Assert.Equal(elements, testHarness.Output);
    }

    [Fact]
    public void TestSortedInputIsNotSupported()
    {
        var chain = new TestChain();
        chain.Main(IdentityMap(), StringSerializer.Instance).Send();
        using StreamTaskMailboxTestHarness<StringTask> testHarness = new StreamTaskTestHarnessBuilder(chain)
            {
                Configure = config => config.SetInputs(
                    new StreamConfig.NetworkInputConfig(
                        StringSerializer.Instance, 0, StreamConfig.InputRequirement.Sorted)),
            }
            .AddInput(StringSerializer.Instance)
            .BuildUnrestored(environment => new StringTask(environment));

        var exception = Assert.Throws<NotSupportedException>(testHarness.Task.Restore);
        Assert.Equal("The input of a task can't be sorted yet.", exception.Message);
        Assert.False(testHarness.Task.IsRunning);
    }

    // ------------------------------------------------------------------------
    //  Utility functions and classes
    // ------------------------------------------------------------------------

    private static CheckpointBarrier Barrier(long checkpointId) =>
        new(checkpointId, checkpointId, CheckpointOptions.ForCheckpointWithDefaultLocation());

    private static StreamMap<string, string> IdentityMap() => new(new IdentityMapFunction());

    private static StreamTaskTestHarnessBuilder CreateBuilder(AbstractStreamOperator<string> @operator)
    {
        var chain = new TestChain();
        chain.Main(@operator, StringSerializer.Instance).Send();
        return CreateBuilder(chain);
    }

    private static StreamTaskTestHarnessBuilder CreateBuilder(
        TestChain chain, TestTaskStateManager? taskStateManager = null) =>
        new(chain) { TaskStateManager = taskStateManager ?? new TestTaskStateManager() };

    private static StreamTaskMailboxTestHarness<StringTask> Create(
        TestChain chain, TestTaskMetrics? metrics = null) =>
        new StreamTaskTestHarnessBuilder(chain) { MetricGroup = (metrics ?? new TestTaskMetrics()).Group }
            .AddInput(StringSerializer.Instance)
            .Build(environment => new StringTask(environment));

    /// <summary>Creates a task that reads two gates with two channels each.</summary>
    private static StreamTaskMailboxTestHarness<StringTask> CreateWithTwoGates(
        AbstractStreamOperator<string> @operator, bool withCheckpoints = false)
    {
        var chain = new TestChain();
        chain.Main(@operator, StringSerializer.Instance).Send();
        var jobConfiguration = new Configuration();
        if (withCheckpoints)
        {
            jobConfiguration.Set(CheckpointingOptions.CheckpointingInterval, TimeSpan.FromSeconds(1));
        }

        return new StreamTaskTestHarnessBuilder(chain)
            {
                JobConfiguration = jobConfiguration,
                CollectNetworkEvents = true,
            }
            .AddInput(StringSerializer.Instance, numChannels: 2, typeNumber: 1)
            .AddInput(StringSerializer.Instance, numChannels: 2, typeNumber: 1)
            .Build(environment => new StringTask(environment));
    }

    internal sealed class ResultPartitionWriterWithAvailabilityHelper(AvailabilityHelper availabilityHelper)
        : MockResultPartitionWriter
    {
        public override Task GetAvailableFuture() => availabilityHelper.GetAvailableFuture();
    }

    private sealed class OpenCloseMapFunction(SharedReference<LifeCycleChecker> checker)
        : RichMapFunction<string, string>
    {
        public override void Open(IOpenContext openContext)
        {
            base.Open(openContext);
            checker.Value.Open();
        }

        public override string Map(string value)
        {
            checker.Value.Use();
            return value;
        }

        public override void Close()
        {
            checker.Value.Close();
            base.Close();
        }
    }

    private sealed class IdentityMapFunction : IMapFunction<string, string>
    {
        public string Map(string value) => value;
    }

    private sealed class IdentityKeySelector : IKeySelector<string, string>
    {
        public string GetKey(string value) => value;
    }

    private sealed class TestOperator(SharedReference<List<bool>> isAliveInFinish)
        : AbstractStreamOperator<string>, IOneInputStreamOperator<string, string>
    {
        public void ProcessElement(StreamRecord<string> element) => Output.Collect(element);

        public override void Finish() =>
            isAliveInFinish.Value.Add(((SystemProcessingTimeService)ContainingTask.TimerService).IsAlive);
    }

    internal sealed class DuplicatingOperator<T> : AbstractStreamOperator<T>, IOneInputStreamOperator<T, T>
    {
        public void ProcessElement(StreamRecord<T> element)
        {
            Output.Collect(element);
            Output.Collect(element);
        }
    }

    private sealed class PassThroughOperator<T> : AbstractStreamOperator<T>, IOneInputStreamOperator<T, T>
    {
        public void ProcessElement(StreamRecord<T> element) => Output.Collect(element);
    }

    internal sealed class OddEvenOperator : AbstractStreamOperator<int>, IOneInputStreamOperator<int, int>
    {
        public static readonly OutputTag<int> OddOutputTag = new("odd");
        private static readonly OutputTag<int> EvenOutputTag = new("even");

        public void ProcessElement(StreamRecord<int> element)
        {
            Output.Collect(element.Value % 2 == 0 ? EvenOutputTag : OddOutputTag, element);
            Output.Collect(element);
        }
    }

    internal sealed class WatermarkMetricOperator
        : AbstractStreamOperator<string>, IOneInputStreamOperator<string, string>
    {
        public void ProcessElement(StreamRecord<string> element) => Output.Collect(element);

        public override void ProcessWatermark(Watermark mark) =>
            Output.EmitWatermark(new Watermark(mark.Timestamp * 2));
    }

    /// <summary>Saves two numbers, and records which ones it gets back.</summary>
    private sealed class TestingStreamOperator(SharedReference<List<int[]?>> restoredElements)
        : AbstractStreamOperator<string>, IOneInputStreamOperator<string, string>
    {
        public override void SnapshotState(IStateSnapshotContext context)
        {
            IListState<int> partitionableState = OperatorStateBackend.GetListState(TestDescriptor);
            partitionableState.Clear();
            partitionableState.Add(42);
            partitionableState.Add(4711);
        }

        public override void InitializeState(IStateInitializationContext context)
        {
            IListState<int> partitionableState = context.OperatorStateStore.GetListState(TestDescriptor);
            restoredElements.Value.Add(context.IsRestored ? [.. partitionableState.Get()!] : null);
        }

        public void ProcessElement(StreamRecord<string> element)
        {
        }
    }

    /// <summary>
    /// An operator that can be triggered whether or not to expect watermarks forwarded to it, toggled by
    /// letting it process special trigger marker records.
    ///
    /// <para>If it receives a watermark when it's not expecting one, it'll throw an exception and
    /// fail.</para>
    /// </summary>
    private class TriggerableFailOnWatermarkTestOperator
        : AbstractStreamOperator<string>, IOneInputStreamOperator<string, string>
    {
        public const string ExpectWatermarksMarker = "EXPECT_WATERMARKS";
        public const string NoWatermarksMarker = "NO_WATERMARKS";

        private bool _expectForwardedWatermarks;

        public void ProcessElement(StreamRecord<string> element)
        {
            Output.Collect(element);
            switch (element.Value)
            {
                case ExpectWatermarksMarker:
                    _expectForwardedWatermarks = true;
                    break;
                case NoWatermarksMarker:
                    _expectForwardedWatermarks = false;
                    break;
                default:
                    HandleElement(element.Value);
                    break;
            }
        }

        public override void ProcessWatermark(Watermark mark)
        {
            if (!_expectForwardedWatermarks)
            {
                throw new FlinkException(
                    $"Received a {mark}, but this operator should not be forwarded watermarks.");
            }

            HandleWatermark(mark);
        }

        protected virtual void HandleElement(string value)
        {
            // do nothing
        }

        protected virtual void HandleWatermark(Watermark mark) => Output.EmitWatermark(mark);
    }

    /// <summary>A <see cref="TriggerableFailOnWatermarkTestOperator"/> that generates watermarks.</summary>
    private sealed class WatermarkGeneratingTestOperator : TriggerableFailOnWatermarkTestOperator
    {
        private long _lastWatermark;

        protected override void HandleElement(string value)
        {
            long timestamp = long.Parse(value, System.Globalization.CultureInfo.InvariantCulture);
            if (timestamp > _lastWatermark)
            {
                Output.EmitWatermark(new Watermark(timestamp));
                _lastWatermark = timestamp;
            }
        }

        protected override void HandleWatermark(Watermark mark)
        {
            if (mark.Equals(Watermark.MaxWatermark))
            {
                Output.EmitWatermark(mark);
                _lastWatermark = long.MaxValue;
            }
        }
    }
}
