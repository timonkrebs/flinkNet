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

using System.Globalization;
using FlinkNet.Api.Common;
using FlinkNet.Api.Common.State;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Api.Tuples;
using FlinkNet.Configuration;
using FlinkNet.Metrics;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Event;
using FlinkNet.Runtime.ExecutionGraphs;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.Metrics.Groups;
using FlinkNet.Runtime.State;
using FlinkNet.Streaming.Api.Functions;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Api.Watermarks;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Streaming.Runtime.WatermarkStatuses;
using FlinkNet.Tests.Runtime.Metrics.Util;
using FlinkNet.Tests.Streaming.Util;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Util;
using Xunit;
using LongWatermark = FlinkNet.Api.Common.Watermarks.LongWatermark;

namespace FlinkNet.Tests.Streaming.Api.Operators;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>Tests for the facilities provided by <see cref="AbstractStreamOperator{TOut}"/>. This mostly
/// tests timers and state and whether they are correctly checkpointed/restored with key-group
/// reshuffling.</summary>
public class AbstractStreamOperatorTest
{
    private static KeyedOneInputStreamOperatorTestHarness<int, Tuple2<int, string>, string> CreateTestHarness(
        int maxParalelism = 1, int numSubtasks = 1, int subtaskIndex = 0) =>
        new(
            new TestOperator(),
            value => value.F0,
            BasicTypeInfo.IntTypeInfo,
            maxParalelism,
            numSubtasks,
            subtaskIndex);

    [Fact]
    public void TestStateDoesNotInterfere()
    {
        using var testHarness = CreateTestHarness();
        testHarness.Open();

        testHarness.ProcessElement(new Tuple2<int, string>(0, "SET_STATE:HELLO"), 0);
        testHarness.ProcessElement(new Tuple2<int, string>(1, "SET_STATE:CIAO"), 0);

        testHarness.ProcessElement(new Tuple2<int, string>(1, "EMIT_STATE"), 0);
        testHarness.ProcessElement(new Tuple2<int, string>(0, "EMIT_STATE"), 0);

        Assert.Equal(new[] { "ON_ELEMENT:1:CIAO", "ON_ELEMENT:0:HELLO" }, ExtractResult(testHarness));
    }

    /// <summary>Verify that firing event-time timers see the state of the key that was active when the timer
    /// was set.</summary>
    [Fact]
    public void TestEventTimeTimersDontInterfere()
    {
        using var testHarness = CreateTestHarness();
        testHarness.Open();

        testHarness.ProcessWatermark(0L);

        testHarness.ProcessElement(new Tuple2<int, string>(1, "SET_EVENT_TIME_TIMER:20"), 0);

        testHarness.ProcessElement(new Tuple2<int, string>(0, "SET_STATE:HELLO"), 0);
        testHarness.ProcessElement(new Tuple2<int, string>(1, "SET_STATE:CIAO"), 0);

        testHarness.ProcessElement(new Tuple2<int, string>(0, "SET_EVENT_TIME_TIMER:10"), 0);

        testHarness.ProcessWatermark(10L);
        Assert.Equal(new[] { "ON_EVENT_TIME:HELLO" }, ExtractResult(testHarness));

        testHarness.ProcessWatermark(20L);
        Assert.Equal(new[] { "ON_EVENT_TIME:CIAO" }, ExtractResult(testHarness));
    }

    /// <summary>Verify that firing processing-time timers see the state of the key that was active when the
    /// timer was set.</summary>
    [Fact]
    public void TestProcessingTimeTimersDontInterfere()
    {
        using var testHarness = CreateTestHarness();
        testHarness.Open();

        testHarness.ProcessingTime = 0L;

        testHarness.ProcessElement(new Tuple2<int, string>(1, "SET_PROC_TIME_TIMER:20"), 0);

        testHarness.ProcessElement(new Tuple2<int, string>(0, "SET_STATE:HELLO"), 0);
        testHarness.ProcessElement(new Tuple2<int, string>(1, "SET_STATE:CIAO"), 0);

        testHarness.ProcessElement(new Tuple2<int, string>(0, "SET_PROC_TIME_TIMER:10"), 0);

        testHarness.ProcessingTime = 10L;
        Assert.Equal(new[] { "ON_PROC_TIME:HELLO" }, ExtractResult(testHarness));

        testHarness.ProcessingTime = 20L;
        Assert.Equal(new[] { "ON_PROC_TIME:CIAO" }, ExtractResult(testHarness));
    }

    /// <summary>Verify that a low-level timer is set for processing-time timers in case of restore.</summary>
    [Fact]
    public void TestEnsureProcessingTimeTimerRegisteredOnRestore()
    {
        OperatorSubtaskState snapshot;
        using (var testHarness = CreateTestHarness())
        {
            testHarness.Open();

            testHarness.ProcessingTime = 0L;

            testHarness.ProcessElement(new Tuple2<int, string>(1, "SET_PROC_TIME_TIMER:20"), 0);

            testHarness.ProcessElement(new Tuple2<int, string>(0, "SET_STATE:HELLO"), 0);
            testHarness.ProcessElement(new Tuple2<int, string>(1, "SET_STATE:CIAO"), 0);

            testHarness.ProcessElement(new Tuple2<int, string>(0, "SET_PROC_TIME_TIMER:10"), 0);

            snapshot = testHarness.Snapshot(0, 0);
        }

        using var testHarness1 = CreateTestHarness();
        testHarness1.ProcessingTime = 0L;

        testHarness1.Setup();
        testHarness1.InitializeState(snapshot);
        testHarness1.Open();

        testHarness1.ProcessingTime = 10L;
        Assert.Equal(new[] { "ON_PROC_TIME:HELLO" }, ExtractResult(testHarness1));

        testHarness1.ProcessingTime = 20L;
        Assert.Equal(new[] { "ON_PROC_TIME:CIAO" }, ExtractResult(testHarness1));
    }

    /// <summary>Verify that timers for the different time domains don't clash.</summary>
    [Fact]
    public void TestProcessingTimeAndEventTimeDontInterfere()
    {
        using var testHarness = CreateTestHarness();
        testHarness.Open();

        testHarness.ProcessingTime = 0L;
        testHarness.ProcessWatermark(0L);

        testHarness.ProcessElement(new Tuple2<int, string>(0, "SET_PROC_TIME_TIMER:10"), 0);
        testHarness.ProcessElement(new Tuple2<int, string>(0, "SET_EVENT_TIME_TIMER:20"), 0);

        testHarness.ProcessElement(new Tuple2<int, string>(0, "SET_STATE:HELLO"), 0);

        testHarness.ProcessWatermark(20L);
        Assert.Equal(new[] { "ON_EVENT_TIME:HELLO" }, ExtractResult(testHarness));

        testHarness.ProcessingTime = 10L;
        Assert.Equal(new[] { "ON_PROC_TIME:HELLO" }, ExtractResult(testHarness));
    }

    /// <summary>Verify that state and timers are checkpointed per key group and that they are correctly
    /// assigned to operator subtasks when restoring.</summary>
    [Fact]
    public void TestStateAndTimerStateShufflingScalingUp()
    {
        const int maxParallelism = 10;

        // first get two keys that will fall into different key-group ranges that go
        // to different operator subtasks when we restore

        // get two sub key-ranges so that we can restore two ranges separately
        var subKeyGroupRange1 = new KeyGroupRange(0, (maxParallelism / 2) - 1);
        var subKeyGroupRange2 = new KeyGroupRange(subKeyGroupRange1.EndKeyGroup + 1, maxParallelism - 1);

        // get two different keys, one per sub range
        int key1 = GetKeyInKeyGroupRange(subKeyGroupRange1, maxParallelism);
        int key2 = GetKeyInKeyGroupRange(subKeyGroupRange2, maxParallelism);

        OperatorSubtaskState snapshot;
        using (var testHarness = CreateTestHarness(maxParallelism))
        {
            testHarness.Open();

            testHarness.ProcessWatermark(0L);
            testHarness.ProcessingTime = 0L;

            testHarness.ProcessElement(new Tuple2<int, string>(key1, "SET_EVENT_TIME_TIMER:10"), 0);
            testHarness.ProcessElement(new Tuple2<int, string>(key2, "SET_EVENT_TIME_TIMER:20"), 0);

            testHarness.ProcessElement(new Tuple2<int, string>(key1, "SET_PROC_TIME_TIMER:10"), 0);
            testHarness.ProcessElement(new Tuple2<int, string>(key2, "SET_PROC_TIME_TIMER:20"), 0);

            testHarness.ProcessElement(new Tuple2<int, string>(key1, "SET_STATE:HELLO"), 0);
            testHarness.ProcessElement(new Tuple2<int, string>(key2, "SET_STATE:CIAO"), 0);

            Assert.Empty(ExtractResult(testHarness));

            snapshot = testHarness.Snapshot(0, 0);
        }

        // now, restore in two operators, first operator 1
        OperatorSubtaskState initState1 =
            AbstractStreamOperatorTestHarness.RepartitionOperatorState(snapshot, maxParallelism, 1, 2, 0);

        using (var testHarness1 = CreateTestHarness(maxParallelism, 2, 0))
        {
            testHarness1.Setup();
            testHarness1.InitializeState(initState1);
            testHarness1.Open();

            testHarness1.ProcessWatermark(10L);
            Assert.Equal(new[] { "ON_EVENT_TIME:HELLO" }, ExtractResult(testHarness1));

            // this should not trigger anything, the trigger for WM=20 should sit in the
            // other operator subtask
            testHarness1.ProcessWatermark(20L);
            Assert.Empty(ExtractResult(testHarness1));

            testHarness1.ProcessingTime = 10L;
            Assert.Equal(new[] { "ON_PROC_TIME:HELLO" }, ExtractResult(testHarness1));

            // this should not trigger anything, the trigger for TIME=20 should sit in the
            // other operator subtask
            testHarness1.ProcessingTime = 20L;
            Assert.Empty(ExtractResult(testHarness1));
        }

        // now, for the second operator
        OperatorSubtaskState initState2 =
            AbstractStreamOperatorTestHarness.RepartitionOperatorState(snapshot, maxParallelism, 1, 2, 1);

        using (var testHarness2 = CreateTestHarness(maxParallelism, 2, 1))
        {
            testHarness2.Setup();
            testHarness2.InitializeState(initState2);
            testHarness2.Open();

            // nothing should happen because this timer is in the other subtask
            testHarness2.ProcessWatermark(10L);
            Assert.Empty(ExtractResult(testHarness2));

            testHarness2.ProcessWatermark(20L);
            Assert.Equal(new[] { "ON_EVENT_TIME:CIAO" }, ExtractResult(testHarness2));

            // nothing should happen because this timer is in the other subtask
            testHarness2.ProcessingTime = 10L;
            Assert.Empty(ExtractResult(testHarness2));

            testHarness2.ProcessingTime = 20L;
            Assert.Equal(new[] { "ON_PROC_TIME:CIAO" }, ExtractResult(testHarness2));
        }
    }

    [Fact]
    public void TestStateAndTimerStateShufflingScalingDown()
    {
        const int maxParallelism = 10;

        // first get two keys that will fall into different key-group ranges that go
        // to different operator subtasks when we restore

        // get two sub key-ranges so that we can restore two ranges separately
        var subKeyGroupRange1 = new KeyGroupRange(0, (maxParallelism / 2) - 1);
        var subKeyGroupRange2 = new KeyGroupRange(subKeyGroupRange1.EndKeyGroup + 1, maxParallelism - 1);

        // get two different keys, one per sub range
        int key1 = GetKeyInKeyGroupRange(subKeyGroupRange1, maxParallelism);
        int key2 = GetKeyInKeyGroupRange(subKeyGroupRange2, maxParallelism);

        // register some state with both instances and scale down to parallelism 1
        OperatorSubtaskState snapshot1;
        using (var testHarness1 = CreateTestHarness(maxParallelism, 2, 0))
        {
            testHarness1.Setup();
            testHarness1.Open();

            testHarness1.ProcessWatermark(0L);
            testHarness1.ProcessingTime = 0L;

            testHarness1.ProcessElement(new Tuple2<int, string>(key1, "SET_EVENT_TIME_TIMER:30"), 0);
            testHarness1.ProcessElement(new Tuple2<int, string>(key1, "SET_PROC_TIME_TIMER:30"), 0);
            testHarness1.ProcessElement(new Tuple2<int, string>(key1, "SET_STATE:HELLO"), 0);

            snapshot1 = testHarness1.Snapshot(0, 0);
        }

        OperatorSubtaskState snapshot2;
        using (var testHarness2 = CreateTestHarness(maxParallelism, 2, 1))
        {
            testHarness2.Setup();
            testHarness2.Open();

            testHarness2.ProcessWatermark(0L);
            testHarness2.ProcessingTime = 0L;

            testHarness2.ProcessElement(new Tuple2<int, string>(key2, "SET_EVENT_TIME_TIMER:40"), 0);
            testHarness2.ProcessElement(new Tuple2<int, string>(key2, "SET_PROC_TIME_TIMER:40"), 0);
            testHarness2.ProcessElement(new Tuple2<int, string>(key2, "SET_STATE:CIAO"), 0);

            snapshot2 = testHarness2.Snapshot(0, 0);
        }

        // take a snapshot from each one of the "parallel" instances of the operator
        // and combine them into one so that we can scale down
        OperatorSubtaskState repackagedState =
            AbstractStreamOperatorTestHarness.RepackageState(snapshot1, snapshot2);

        OperatorSubtaskState initSubTaskState = AbstractStreamOperatorTestHarness.RepartitionOperatorState(
            repackagedState, maxParallelism, 2, 1, 0);

        using var testHarness3 = CreateTestHarness(maxParallelism);
        testHarness3.Setup();
        testHarness3.InitializeState(initSubTaskState);
        testHarness3.Open();

        testHarness3.ProcessWatermark(30L);
        Assert.Equal(new[] { "ON_EVENT_TIME:HELLO" }, ExtractResult(testHarness3));

        testHarness3.ProcessWatermark(40L);
        Assert.Equal(new[] { "ON_EVENT_TIME:CIAO" }, ExtractResult(testHarness3));

        testHarness3.ProcessingTime = 30L;
        Assert.Equal(new[] { "ON_PROC_TIME:HELLO" }, ExtractResult(testHarness3));

        testHarness3.ProcessingTime = 40L;
        Assert.Equal(new[] { "ON_PROC_TIME:CIAO" }, ExtractResult(testHarness3));
    }

    [Fact]
    public void TestCustomRawKeyedStateSnapshotAndRestore()
    {
        // setup: 10 key groups, all assigned to single subtask
        const int maxParallelism = 10;

        int[] keyGroupsToWrite = [2, 3, 8];
        byte[] testSnapshotData = "TEST"u8.ToArray();
        var testOperator = new CustomRawKeyedStateTestOperator(testSnapshotData, keyGroupsToWrite);

        // snapshot and then restore
        OperatorSubtaskState snapshot;
        using (var testHarness = NewTestHarness())
        {
            testHarness.Setup();
            testHarness.Open();
            snapshot = testHarness.Snapshot(0, 0);
        }

        using (var testHarness = NewTestHarness())
        {
            testHarness.Setup();
            testHarness.InitializeState(snapshot);
            testHarness.Open();
        }

        Assert.Equal(keyGroupsToWrite, testOperator.RestoredRawKeyedState.Keys.Order());
        Assert.All(testOperator.RestoredRawKeyedState.Values, data => Assert.Equal(testSnapshotData, data));

        KeyedOneInputStreamOperatorTestHarness<string, string, string> NewTestHarness() =>
            new(testOperator, input => input, BasicTypeInfo.StringTypeInfo, maxParallelism);
    }

    [Fact]
    public void TestIdleWatermarkHandling()
    {
        using var testHarness = CreateWatermarkTestHarness();
        testHarness.Setup();
        testHarness.Open();
        testHarness.ProcessElement1(1L, 1L);
        testHarness.ProcessElement1(3L, 3L);
        testHarness.ProcessElement1(4L, 4L);
        testHarness.ProcessWatermark1(new Watermark(1L));
        Assert.Empty(testHarness.Output);

        testHarness.ProcessWatermarkStatus2(WatermarkStatus.Idle);
        List<object> expectedOutput = [new StreamRecord<long>(1L), new Watermark(1L)];
        TestHarnessUtil.AssertOutputEquals(expectedOutput, testHarness.Output);

        testHarness.ProcessWatermark1(new Watermark(3L));
        expectedOutput.Add(new StreamRecord<long>(3L));
        expectedOutput.Add(new Watermark(3L));
        TestHarnessUtil.AssertOutputEquals(expectedOutput, testHarness.Output);

        testHarness.ProcessWatermarkStatus2(WatermarkStatus.Active);

        // the other input is active now, we should not emit the watermark
        testHarness.ProcessWatermark1(new Watermark(4L));
        TestHarnessUtil.AssertOutputEquals(expectedOutput, testHarness.Output);
    }

    [Fact]
    public void TestIdlenessForwarding()
    {
        using var testHarness = CreateWatermarkTestHarness();
        testHarness.Setup();
        testHarness.Open();

        testHarness.ProcessWatermarkStatus1(WatermarkStatus.Idle);
        testHarness.ProcessWatermarkStatus2(WatermarkStatus.Idle);

        TestHarnessUtil.AssertOutputEquals([WatermarkStatus.Idle], testHarness.Output);
    }

    [Fact]
    public void TestTwoInputsRecordAttributesForwarding()
    {
        using var testHarness = CreateWatermarkTestHarness();
        testHarness.Setup();
        testHarness.Open();
        RecordAttributes backlogRecordAttributes = new RecordAttributesBuilder([]).SetBacklog(true).Build();
        RecordAttributes nonBacklogRecordAttributes =
            new RecordAttributesBuilder([]).SetBacklog(false).Build();

        testHarness.ProcessRecordAttributes1(backlogRecordAttributes);
        testHarness.ProcessRecordAttributes2(backlogRecordAttributes);
        List<object> expectedOutput = [backlogRecordAttributes, backlogRecordAttributes];
        TestHarnessUtil.AssertOutputEquals(expectedOutput, testHarness.Output);

        testHarness.ProcessRecordAttributes1(nonBacklogRecordAttributes);
        testHarness.ProcessRecordAttributes2(nonBacklogRecordAttributes);
        expectedOutput.Add(backlogRecordAttributes);
        expectedOutput.Add(nonBacklogRecordAttributes);
        TestHarnessUtil.AssertOutputEquals(expectedOutput, testHarness.Output);
    }

    /// <summary>Not in Java: nothing is known about the other input yet.</summary>
    [Fact]
    public void TestRecordAttributesOfOnlyOneOfTwoInputs()
    {
        RecordAttributes attributes = new RecordAttributesBuilder([]).SetBacklog(false).Build();
        foreach (bool isFirstInput in new[] { true, false })
        {
            using var testHarness = CreateWatermarkTestHarness();
            testHarness.Setup();
            testHarness.Open();

            if (isFirstInput)
            {
                testHarness.ProcessRecordAttributes1(attributes);
            }
            else
            {
                testHarness.ProcessRecordAttributes2(attributes);
            }

            TestHarnessUtil.AssertOutputEquals([attributes], testHarness.Output);
        }
    }

    [Fact]
    public void TestOneInputRecordAttributesForwarding()
    {
        using var testHarness = CreateTestHarness();
        testHarness.Open();
        RecordAttributes backlogRecordAttributes = new RecordAttributesBuilder([]).SetBacklog(true).Build();
        RecordAttributes nonBacklogRecordAttributes =
            new RecordAttributesBuilder([]).SetBacklog(false).Build();

        testHarness.ProcessRecordAttributes(backlogRecordAttributes);
        testHarness.ProcessRecordAttributes(nonBacklogRecordAttributes);

        TestHarnessUtil.AssertOutputEquals(
            [backlogRecordAttributes, nonBacklogRecordAttributes], testHarness.Output);
    }

    /// <summary>Not in Java: a key can have its state deleted, and other keys keep theirs.</summary>
    [Fact]
    public void TestDeleteState()
    {
        using var testHarness = CreateTestHarness();
        testHarness.Open();

        testHarness.ProcessElement(new Tuple2<int, string>(0, "SET_STATE:HELLO"), 0);
        testHarness.ProcessElement(new Tuple2<int, string>(1, "SET_STATE:CIAO"), 0);
        testHarness.ProcessElement(new Tuple2<int, string>(0, "DELETE_STATE"), 0);
        testHarness.ProcessElement(new Tuple2<int, string>(0, "EMIT_STATE"), 0);
        testHarness.ProcessElement(new Tuple2<int, string>(1, "EMIT_STATE"), 0);

        Assert.Equal(new[] { "ON_ELEMENT:0:", "ON_ELEMENT:1:CIAO" }, ExtractResult(testHarness));
        Assert.Equal(1, testHarness.NumKeyedStateEntries());
    }

    /// <summary>Not in Java: the histogram with the latency has a limited size.</summary>
    [Theory]
    [InlineData(3, 3)]
    [InlineData(0, 128)]
    [InlineData(-1, 128)]
    public void TestLatencyMarkersAreReportedAndForwarded(int historySize, int expectedHistorySize)
    {
        var histograms = new List<IHistogram>();
        var registry = new TestingMetricRegistry
        {
            RegisterConsumer = (metric, metricName, _) =>
            {
                if (metricName == "latency")
                {
                    histograms.Add((IHistogram)metric);
                }
            },
        };
        var configuration = new Configuration();
        configuration.Set(MetricOptions.LatencyHistorySize, historySize);
        using var testHarness = new KeyedOneInputStreamOperatorTestHarness<int, Tuple2<int, string>, string>(
            new TestOperator(),
            value => value.F0,
            BasicTypeInfo.IntTypeInfo,
            new TestEnvironment
            {
                TaskManagerInfo = new TestTaskManagerRuntimeInfo(configuration),
                MetricGroup = new TaskManagerMetricGroup(registry, "host", "id")
                    .AddJob(new JobID(), "job")
                    .AddTask(ExecutionAttemptID.RandomId(), "task")!,
            });
        testHarness.Open();
        var marker = new LatencyMarker(5, new OperatorID(), 0);

        for (int i = 0; i < 200; i++)
        {
            testHarness.Operator.ProcessLatencyMarker(marker);
        }

        TestHarnessUtil.AssertOutputEquals(Enumerable.Repeat<object>(marker, 200), testHarness.Output);
        IHistogram latency = Assert.Single(histograms);
        Assert.Equal(200, latency.Count);
        Assert.Equal(expectedHistorySize, latency.GetStatistics().Size);
    }

    /// <summary>Not in Java: what an operator receives besides records and watermarks goes to its
    /// output.</summary>
    [Fact]
    public void TestOtherElementsAreForwarded()
    {
        using var testHarness = CreateWatermarkTestHarness();
        testHarness.Open();
        AbstractStreamOperator<long> @operator = testHarness.Operator;
        LatencyMarker[] markers =
            [.. Enumerable.Range(1, 2).Select(time => new LatencyMarker(time, new OperatorID(), 0))];
        WatermarkEvent[] watermarks =
        [
            .. Enumerable.Range(1, 3)
                .Select(value => new WatermarkEvent(new LongWatermark(value, "id"), isAligned: false)),
        ];

        @operator.ProcessLatencyMarker1(markers[0]);
        @operator.ProcessLatencyMarker2(markers[1]);
        @operator.ProcessWatermark(watermarks[0]);
        @operator.ProcessWatermark1(watermarks[1]);
        @operator.ProcessWatermark2(watermarks[2]);
        @operator.ProcessWatermarkStatus(WatermarkStatus.Idle);

        TestHarnessUtil.AssertOutputEquals(
            [.. markers, .. watermarks, WatermarkStatus.Idle], testHarness.Output);
    }

    /// <summary>Not in Java: a state backend can listen to checkpoints, and it is released with the
    /// operator.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestStateBackendHearsOfCheckpoints(bool hasFunction)
    {
        var stateBackend = new RecordingStateBackend();
        AbstractStreamOperator<string> @operator =
            hasFunction
                ? new KeyedProcessOperator<int, Tuple2<int, string>, string>(new Function())
                : new TestOperator();
        using var testHarness = new KeyedOneInputStreamOperatorTestHarness<int, Tuple2<int, string>, string>(
            (IOneInputStreamOperator<Tuple2<int, string>, string>)@operator,
            value => value.F0,
            BasicTypeInfo.IntTypeInfo)
        {
            StateBackend = stateBackend,
        };
        testHarness.Open();

        testHarness.NotifyOfCompletedCheckpoint(3);
        @operator.NotifyCheckpointAborted(4);
        testHarness.Close();

        Assert.Equal(
            new[] { "NotifyCheckpointComplete(3)", "NotifyCheckpointAborted(4)", "Close", "Dispose" },
            stateBackend.Calls);
    }

    /// <summary>Not in Java: some state backends don't save the timers, so the operator has to do
    /// it.</summary>
    [Fact]
    public void TestTimersInRawKeyedState()
    {
        OperatorSubtaskState state;
        using (var testHarness = CreateTestHarness(maxParalelism: 10))
        {
            testHarness.StateBackend =
                new RecordingStateBackend { RequiresLegacySynchronousTimerSnapshots = true };
            testHarness.Open();
            for (int key = 0; key < 5; key++)
            {
                testHarness.ProcessElement(new Tuple2<int, string>(key, "SET_EVENT_TIME_TIMER:10"), 0);
                testHarness.ProcessElement(new Tuple2<int, string>(key, "SET_PROC_TIME_TIMER:20"), 0);
            }
            state = testHarness.Snapshot(0, 0);
        }

        using var restoredHarness = CreateTestHarness(maxParalelism: 10);
        restoredHarness.InitializeState(new OperatorSubtaskState { RawKeyedState = state.RawKeyedState });
        restoredHarness.Open();

        Assert.Equal(5, restoredHarness.NumEventTimeTimers());
        Assert.Equal(5, restoredHarness.NumProcessingTimeTimers());
        restoredHarness.ProcessWatermark(10);
        restoredHarness.ProcessingTime = 20;
        Assert.Equal(
            Enumerable.Repeat("ON_EVENT_TIME:", 5).Concat(Enumerable.Repeat("ON_PROC_TIME:", 5)),
            ExtractResult(restoredHarness));
    }

    /// <summary>Not in Java: with other state backends, the timers are part of the managed state.</summary>
    [Fact]
    public void TestTimersInManagedKeyedState()
    {
        using var testHarness = CreateTestHarness();
        testHarness.Open();
        testHarness.ProcessElement(new Tuple2<int, string>(0, "SET_EVENT_TIME_TIMER:10"), 0);

        OperatorSubtaskState state = testHarness.Snapshot(0, 0);

        Assert.Empty(state.RawKeyedState);
        Assert.Single(state.ManagedKeyedState);
    }

    /// <summary>Not in Java: without keys, there is neither keyed state nor a timer service.</summary>
    [Fact]
    public void TestStateAndTimersNeedKeys()
    {
        var @operator = new TestOperator();
        using var testHarness =
            new OneInputStreamOperatorTestHarness<Tuple2<int, string>, string>(@operator);
        testHarness.Setup();
        testHarness.InitializeEmptyState();

        Assert.Equal(
            "The timer service has not been initialized.",
            Assert.Throws<FlinkRuntimeException>(testHarness.Open).Message);
        Assert.StartsWith(
            "Cannot create partitioned state. The keyed state backend has not been set.",
            Assert.Throws<InvalidOperationException>(() => testHarness.ProcessElement(
                new Tuple2<int, string>(0, "SET_STATE:HELLO"), 0)).Message);
        Assert.Equal(
            "Key can only be retrieved on KeyedStream.",
            Assert.Throws<NotSupportedException>(() => @operator.CurrentKey).Message);
        Assert.Null(@operator.GetKeyedStateBackend<int>());
        Assert.Null(@operator.KeyedStateStore);
        Assert.False(@operator.HasKeyContext1);
        Assert.False(@operator.UseInterruptibleTimers(new Configuration()));
    }

    /// <summary>Not in Java, which would only fail with a <c>ClassCastException</c> when a timer
    /// fires.</summary>
    [Fact]
    public void TestTimersNeedTheTypeOfTheKeys()
    {
        using var testHarness = new KeyedOneInputStreamOperatorTestHarness<long, Tuple2<int, string>, string>(
            new TestOperator(), value => value.F0, BasicTypeInfo.LongTypeInfo);

        var exception = Assert.Throws<InvalidOperationException>(testHarness.Open);

        Assert.Equal(
            "The timer service 'test-timers' is for keys of the type System.Int32, but the keys of the "
                + "operator have another type, since their serializer is a "
                + "FlinkNet.Api.Common.TypeUtils.Base.LongSerializer.",
            exception.Message);
    }

    /// <summary>Not in Java: an operator can prepare something before its state is initialized.</summary>
    [Fact]
    public void TestBeforeInitializeStateHandler()
    {
        var @operator = new PreparingOperator();
        using var testHarness = new OneInputStreamOperatorTestHarness<string, string>(@operator);

        testHarness.InitializeEmptyState();

        Assert.Equal(["BeforeInitializeStateHandler", "InitializeState"], @operator.Calls);
    }

    /// <summary>Not in Java: a failure in the state of an operator declines the checkpoint, and leaves no
    /// files or futures behind.</summary>
    [Fact]
    public void TestFailingSnapshot()
    {
        var failure = new IOException("Expected exception.");
        using var testHarness = new OneInputStreamOperatorTestHarness<string, string>(
            new FailingSnapshotOperator(failure));
        testHarness.Open();

        var exception = Assert.Throws<CheckpointException>(() => testHarness.Snapshot(7, 0));

        Assert.StartsWith("Could not complete snapshot 7 for operator MockTask (1/1)#0.", exception.Message);
        Assert.Equal(CheckpointFailureReason.CheckpointDeclined, exception.CheckpointFailureReason);
        Assert.Same(failure, exception.InnerException);
    }

    /// <summary>Extracts the result values form the test harness and clear the output queue.</summary>
    private static IReadOnlyList<T> ExtractResult<TIn, T>(
        OneInputStreamOperatorTestHarness<TIn, T> testHarness)
    {
        IReadOnlyList<T> result = testHarness.ExtractOutputValues();
        testHarness.Output.Clear();
        return result;
    }

    private static KeyedTwoInputStreamOperatorTestHarness<int, long, long, long>
        CreateWatermarkTestHarness() =>
        new(new WatermarkTestingOperator(), _ => 0, _ => 0, BasicTypeInfo.IntTypeInfo);

    private sealed class WatermarkTestingOperator
        : AbstractStreamOperator<long>,
            ITwoInputStreamOperator<long, long, long>,
            ITriggerable<int, VoidNamespace>
    {
        private IInternalTimerService<VoidNamespace> _timerService = null!;

        public override void Open()
        {
            base.Open();

            _timerService = GetInternalTimerService("test-timers", VoidNamespaceSerializer.Instance, this);
        }

        public void OnEventTime(IInternalTimer<int, VoidNamespace> timer) =>
            Output.Collect(new StreamRecord<long>(timer.Timestamp));

        public void OnProcessingTime(IInternalTimer<int, VoidNamespace> timer)
        {
        }

        public void ProcessElement1(StreamRecord<long> element) =>
            _timerService.RegisterEventTimeTimer(VoidNamespace.Instance, element.Value);

        public void ProcessElement2(StreamRecord<long> element) =>
            _timerService.RegisterEventTimeTimer(VoidNamespace.Instance, element.Value);
    }

    /// <summary>Testing operator that can respond to commands by either setting/deleting state, emitting
    /// state or setting timers.</summary>
    private sealed class TestOperator
        : AbstractStreamOperator<string>,
            IOneInputStreamOperator<Tuple2<int, string>, string>,
            ITriggerable<int, VoidNamespace>
    {
        private readonly ValueStateDescriptor<string> _stateDescriptor =
            new("state", StringSerializer.Instance);

        private IInternalTimerService<VoidNamespace> _timerService = null!;

        public override void Open()
        {
            base.Open();

            _timerService = GetInternalTimerService("test-timers", VoidNamespaceSerializer.Instance, this);
        }

        public void ProcessElement(StreamRecord<Tuple2<int, string>> element)
        {
            string[] command = element.Value.F1!.Split(':');
            switch (command[0])
            {
                case "SET_STATE":
                    GetPartitionedState(_stateDescriptor).Update(command[1]);
                    break;
                case "DELETE_STATE":
                    GetPartitionedState(_stateDescriptor).Clear();
                    break;
                case "SET_EVENT_TIME_TIMER":
                    _timerService.RegisterEventTimeTimer(
                        VoidNamespace.Instance, long.Parse(command[1], CultureInfo.InvariantCulture));
                    break;
                case "SET_PROC_TIME_TIMER":
                    _timerService.RegisterProcessingTimeTimer(
                        VoidNamespace.Instance, long.Parse(command[1], CultureInfo.InvariantCulture));
                    break;
                case "EMIT_STATE":
                    string? stateValue = GetPartitionedState(_stateDescriptor).Value();
                    Output.Collect(
                        new StreamRecord<string>("ON_ELEMENT:" + element.Value.F0 + ":" + stateValue));
                    break;
                default:
                    throw new ArgumentException(command[0]);
            }
        }

        public void OnEventTime(IInternalTimer<int, VoidNamespace> timer) =>
            Output.Collect(new StreamRecord<string>(
                "ON_EVENT_TIME:" + GetPartitionedState(_stateDescriptor).Value()));

        public void OnProcessingTime(IInternalTimer<int, VoidNamespace> timer) =>
            Output.Collect(new StreamRecord<string>(
                "ON_PROC_TIME:" + GetPartitionedState(_stateDescriptor).Value()));
    }

    /// <summary>Operator that writes arbitrary bytes to raw keyed state on snapshots.</summary>
    private sealed class CustomRawKeyedStateTestOperator(byte[] snapshotBytes, int[] keyGroupsToWrite)
        : AbstractStreamOperator<string>, IOneInputStreamOperator<string, string>
    {
        public Dictionary<int, byte[]> RestoredRawKeyedState { get; } = [];

        protected override bool IsUsingCustomRawKeyedState => true;

        public void ProcessElement(StreamRecord<string> element)
        {
            // do nothing
        }

        public override void SnapshotState(IStateSnapshotContext context)
        {
            base.SnapshotState(context);

            using KeyedStateCheckpointOutputStream rawKeyedStateStream =
                context.GetRawKeyedOperatorStateOutput();
            foreach (int keyGroupId in keyGroupsToWrite)
            {
                rawKeyedStateStream.StartNewKeyGroup(keyGroupId);
                rawKeyedStateStream.Write(snapshotBytes);
            }
        }

        public override void InitializeState(IStateInitializationContext context)
        {
            base.InitializeState(context);

            foreach (KeyGroupStatePartitionStreamProvider streamProvider in context.RawKeyedStateInputs)
            {
                byte[] readBuffer = new byte[snapshotBytes.Length];
                streamProvider.GetStream().ReadExactly(readBuffer);
                RestoredRawKeyedState.Add(streamProvider.KeyGroupId, readBuffer);
            }
        }
    }

    private sealed class Function : KeyedProcessFunction<int, Tuple2<int, string>, string>
    {
        public override void ProcessElement(
            Tuple2<int, string> value, Context ctx, ICollector<string> output)
        {
        }
    }

    private sealed class PreparingOperator
        : AbstractStreamOperator<string>, IOneInputStreamOperator<string, string>
    {
        public List<string> Calls { get; } = [];

        protected override void BeforeInitializeStateHandler() =>
            Calls.Add(nameof(BeforeInitializeStateHandler));

        public override void InitializeState(IStateInitializationContext context) =>
            Calls.Add(nameof(InitializeState));

        public void ProcessElement(StreamRecord<string> element) => throw new NotSupportedException();
    }

    private sealed class FailingSnapshotOperator(Exception failure)
        : AbstractStreamOperator<string>, IOneInputStreamOperator<string, string>
    {
        public void ProcessElement(StreamRecord<string> element)
        {
        }

        public override void SnapshotState(IStateSnapshotContext context) => throw failure;
    }

    private static int GetKeyInKeyGroupRange(KeyGroupRange range, int maxParallelism) =>
        Enumerable.Range(0, int.MaxValue)
            .First(key => range.Contains(KeyGroupRangeAssignment.AssignToKeyGroup(key, maxParallelism)));
}
