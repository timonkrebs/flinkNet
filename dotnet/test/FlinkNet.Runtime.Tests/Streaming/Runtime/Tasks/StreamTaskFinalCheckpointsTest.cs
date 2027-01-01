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

using FlinkNet.Api.Common.State;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Configuration;
using FlinkNet.Core.Execution;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Checkpoint.Channel;
using FlinkNet.Runtime.Execution;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Runtime.State;
using FlinkNet.Streaming.Api.Graph;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Api.Watermarks;
using FlinkNet.Streaming.Runtime.Io;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Streaming.Runtime.Tasks;
using FlinkNet.Tests.Runtime.Io.Network.Partition;
using FlinkNet.Tests.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Tests.Streaming.Util;
using FlinkNet.Tests.TestUtils;
using Xunit;

namespace FlinkNet.Tests.Streaming.Runtime.Tasks;

using CheckpointType = FlinkNet.Runtime.Checkpoint.CheckpointType;
using Configuration = FlinkNet.Configuration.Configuration;
using StringTask = OneInputStreamTask<string, string>;

/// <summary>
/// Tests the behavior of <see cref="StreamTask"/> related to final checkpoint.
///
/// <para>PORT NOTE: Java's tests with unaligned checkpoints follow with those.</para>
/// </summary>
public sealed class StreamTaskFinalCheckpointsTest : IDisposable
{
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(60);

    /// <summary>Gives a task the time to do something wrong.</summary>
    private static readonly TimeSpan ConcurrentEventWaitPeriod = TimeSpan.FromMilliseconds(50);

    /// <summary>The outputs of the tested task, whose readers don't confirm anything by
    /// themselves.</summary>
    private readonly PipelinedResultPartition[] _partitions =
    [
        PartitionTestUtils.CreatePartition(ResultPartitionType.PipelinedBounded),
        PartitionTestUtils.CreatePartition(ResultPartitionType.PipelinedBounded),
    ];

    public StreamTaskFinalCheckpointsTest() => Array.ForEach(_partitions, partition => partition.Setup());

    public void Dispose() => Array.ForEach(_partitions, partition => partition.Dispose());

    [Fact]
    public void TestCheckpointDoneOnFinishedOperator()
    {
        var isFinished = new SharedReference<List<bool>>([]);
        var chain = new TestChain();
        chain.Main(new FinishingOperator(isFinished), StringSerializer.Instance).Send();
        using StreamTaskMailboxTestHarness<StringTask> harness = new StreamTaskTestHarnessBuilder(chain)
            .AddInput(StringSerializer.Instance)
            .Build(environment => new StringTask(environment));
        // keeps the mailbox from suspending
        harness.AutoProcess = false;
        harness.ProcessElement(new StreamRecord<string>("1"));

        harness.Task.OperatorChain!.FinishOperators(StopMode.Drain);
        Assert.Equal([true], isFinished.Value);

        harness.Task.TriggerCheckpointOnBarrier(
            new CheckpointMetaData(2, 0),
            CheckpointOptions.ForCheckpointWithDefaultLocation(),
            CreateCheckpointMetrics());
        WaitForReport(harness, 2);
    }

    /// <summary>
    /// Without checkpoints, a task ends as soon as it has sent everything.
    ///
    /// <para>PORT NOTE: Java's test only checks that nothing is sent before the task reads the end of its
    /// input.</para>
    /// </summary>
    [Fact]
    public void TestNotWaitingForAllRecordsProcessedIfCheckpointNotEnabled()
    {
        using StreamTaskMailboxTestHarness<StringTask> testHarness = Create(new EmptyOperator(), false);

        testHarness.WaitForTaskCompletion();
        testHarness.FinishProcessing();

        Assert.All(_partitions, partition => Assert.False(partition.AllDataProcessedFuture.IsCompleted));
        // only the event with the end of data
        AssertNumberOfQueuedBuffers(1);
    }

    [Fact]
    public void TestWaitingForFinalCheckpoint()
    {
        using StreamTaskMailboxTestHarness<StringTask> testHarness = Create(new EmptyOperator());
        CompleteCheckpoints(testHarness);

        TestCheckpointsWithFinishedChannels(
            testHarness, CheckpointOptions.ForCheckpointWithDefaultLocation());

        Assert.Equal(6, testHarness.TaskStateManager.NotifiedCompletedCheckpointId);
    }

    [Fact]
    public void TestTriggeringAlignedNoTimeoutCheckpointWithFinishedChannels()
    {
        using StreamTaskMailboxTestHarness<StringTask> testHarness = Create(new EmptyOperator());
        CompleteCheckpoints(testHarness);
        int[] resumedCount = new int[3];
        for (int i = 0; i < resumedCount.Length; i++)
        {
            int channel = i;
            ((TestInputChannel)testHarness.InputGates[0].InputGate.GetChannel(channel)).ActionOnResumed =
                () => resumedCount[channel]++;
        }

        TestCheckpointsWithFinishedChannels(
            testHarness,
            CheckpointOptions.AlignedNoTimeout(
                CheckpointType.Checkpoint, CheckpointStorageLocationReference.Default));

        Assert.All(resumedCount, count => Assert.Equal(0, count));
    }

    private void TestCheckpointsWithFinishedChannels(
        StreamTaskMailboxTestHarness<StringTask> testHarness, CheckpointOptions checkpointOptions)
    {
        // Tests triggering checkpoint when all the inputs are alive.
        ProcessMailTillCheckpointSucceeds(testHarness, 2, checkpointOptions);

        // Tests triggering checkpoint after some inputs have received EndOfPartition.
        testHarness.ProcessEvent(new EndOfData(StopMode.Drain), 0, 0);
        testHarness.ProcessEvent(EndOfPartitionEvent.Instance, 0, 0);
        ProcessMailTillCheckpointSucceeds(testHarness, 4, checkpointOptions);

        // Tests triggering checkpoint after received all the inputs have received EndOfPartition.
        testHarness.ProcessEvent(new EndOfData(StopMode.Drain), 0, 1);
        testHarness.ProcessEvent(new EndOfData(StopMode.Drain), 0, 2);
        testHarness.ProcessEvent(EndOfPartitionEvent.Instance, 0, 1);
        testHarness.ProcessEvent(EndOfPartitionEvent.Instance, 0, 2);
        Task<bool> checkpointFuture = TriggerCheckpoint(testHarness, 6, checkpointOptions);
        NotifyAllDataProcessedAfter(checkpointFuture);

        // The checkpoint 6 would be triggered successfully.
        testHarness.FinishProcessing();
        Assert.True(checkpointFuture.IsCompleted);
        WaitForReport(testHarness, 6);

        // Each result partition should have emitted 3 barriers and 1 event with the end of data.
        AssertNumberOfQueuedBuffers(4);
    }

    [Fact]
    public void TestWaitingForFinalCheckpointNotTheFirsNotifiedComplete()
    {
        using StreamTaskMailboxTestHarness<StringTask> testHarness = Create(new EmptyOperator());
        // complete only the third checkpoint
        CompleteCheckpoints(testHarness, 3);

        // finish data on all channels
        testHarness.WaitForTaskCompletion();

        // trigger the first checkpoint
        NotifyAllDataProcessedAfter(TriggerCheckpoint(testHarness, 1));
        testHarness.ProcessAll();
        WaitForReport(testHarness, 1);

        // trigger a second checkpoint
        TriggerCheckpoint(testHarness, 2);
        testHarness.ProcessAll();
        WaitForReport(testHarness, 2);

        // trigger the third checkpoint
        TriggerCheckpoint(testHarness, 3);
        testHarness.ProcessAll();
        testHarness.FinishProcessing();

        WaitForReport(testHarness, 3);
        Assert.Equal(3, testHarness.TaskStateManager.NotifiedCompletedCheckpointId);

        // Each result partition should have emitted 3 barriers and 1 event with the end of data.
        AssertNumberOfQueuedBuffers(4);
    }

    [Fact]
    public void TestTriggerStopWithSavepointWhenWaitingForFinalCheckpoint()
    {
        using StreamTaskMailboxTestHarness<StringTask> testHarness = Create(new EmptyOperator());

        // Tests triggering checkpoint after received all the inputs have received EndOfPartition.
        testHarness.WaitForTaskCompletion();
        TestStopWithSavepointAfterFinalCheckpoint(testHarness, SavepointType.Terminate);

        // Each result partition should have emitted 2 barriers and 1 event with the end of data.
        AssertNumberOfQueuedBuffers(3);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestTriggerStopWithSavepointWhenWaitingForFinalCheckpointOnSourceTask(bool drain)
    {
        using StreamTaskMailboxTestHarness<ImmediatelyFinishingTask> testHarness =
            CreateBuilder(new EmptyOperator(), withCheckpoints: true)
                .Build(environment => new ImmediatelyFinishingTask(environment));

        testHarness.ProcessAll();
        TestStopWithSavepointAfterFinalCheckpoint(
            testHarness, drain ? SavepointType.Terminate : SavepointType.Suspend);
    }

    private void TestStopWithSavepointAfterFinalCheckpoint<TTask>(
        StreamTaskMailboxTestHarness<TTask> testHarness,
        Func<SavepointFormatType, SavepointType> savepointType)
        where TTask : StreamTask
    {
        const long FinalCheckpointId = 6;
        const long SyncSavepointId = 7;
        testHarness.TaskStateManager.OnReported = checkpointId =>
        {
            if (checkpointId == SyncSavepointId)
            {
                // complete the final checkpoint when sync savepoint acknowledged; we should wait for the
                // sync savepoint to complete
                testHarness.Task.NotifyCheckpointCompleteAsync(FinalCheckpointId);
                // Give some potential time for the task to finish before the savepoint is notified complete
                Thread.Sleep(ConcurrentEventWaitPeriod);
                testHarness.Task.NotifyCheckpointCompleteAsync(SyncSavepointId);
            }
        };

        // trigger the final checkpoint
        Task<bool> checkpointFuture = TriggerCheckpoint(testHarness, FinalCheckpointId);
        NotifyAllDataProcessedAfter(checkpointFuture);

        // trigger the synchronous savepoint
        Task<bool> savepointFuture = TriggerCheckpoint(
            testHarness,
            SyncSavepointId,
            CheckpointOptions.AlignedNoTimeout(
                savepointType(SavepointFormatType.Canonical), CheckpointStorageLocationReference.Default));

        // The checkpoint 6 would be triggered successfully.
        testHarness.FinishProcessing();
        Assert.True(checkpointFuture.IsCompleted);
        Assert.True(savepointFuture.IsCompleted);
        WaitForReport(testHarness, SyncSavepointId);
        Assert.Equal(SyncSavepointId, testHarness.TaskStateManager.NotifiedCompletedCheckpointId);
    }

    [Fact]
    public void TestReportOperatorsFinishedInCheckpoint()
    {
        using StreamTaskMailboxTestHarness<StringTask> testHarness = Create(new StatefulOperator());
        CompleteCheckpoints(testHarness);

        // Trigger the first checkpoint before we call operators' finish method.
        ProcessMailTillCheckpointSucceeds(
            testHarness, 2, CheckpointOptions.ForCheckpointWithDefaultLocation());
        Assert.False(testHarness.TaskStateManager.Reports[2].AcknowledgedState!.IsTaskFinished);

        // Trigger the first checkpoint after we call operators' finish method. The checkpoint is added to
        // the mailbox and will be processed in the mailbox loop after call operators' finish method in the
        // AfterInvoke() method.
        for (int channel = 0; channel < 3; channel++)
        {
            testHarness.ProcessEvent(new EndOfData(StopMode.Drain), 0, channel);
        }

        Task<bool> checkpointFuture = TriggerCheckpoint(testHarness, 4);
        NotifyAllDataProcessedAfter(checkpointFuture);
        testHarness.ProcessAll();
        testHarness.FinishProcessing();
        Assert.True(checkpointFuture.IsCompleted);

        WaitForReport(testHarness, 4);
        Assert.True(testHarness.TaskStateManager.Reports[4].AcknowledgedState!.IsTaskFinished);
    }

    [Fact]
    public void TestWaitingForPendingCheckpointsOnFinished()
    {
        const long DelayedCheckpointId = 2;
        bool isAcknowledged = false;
        using StreamTaskMailboxTestHarness<StringTask> harness = Create(new EmptyOperator());
        harness.TaskStateManager.OnReported = checkpointId =>
        {
            if (checkpointId == DelayedCheckpointId)
            {
                // Give some potential time for the task to finish before the checkpoint is acknowledged,
                // also do not notify its completion
                Thread.Sleep(ConcurrentEventWaitPeriod);
                Volatile.Write(ref isAcknowledged, true);
            }
            else
            {
                harness.Task.NotifyCheckpointCompleteAsync(checkpointId);
            }
        };
        NotifyAllDataProcessedAfter(Task.CompletedTask);

        // finish all data
        harness.WaitForTaskCompletion();
        // trigger the final checkpoint
        harness.Task.TriggerCheckpointOnBarrier(
            new CheckpointMetaData(1, 101),
            CheckpointOptions.ForCheckpointWithDefaultLocation(),
            CreateCheckpointMetrics());

        // trigger another checkpoint that we want to complete before finishing the task
        harness.Task.TriggerCheckpointOnBarrier(
            new CheckpointMetaData(DelayedCheckpointId, 101),
            CheckpointOptions.ForCheckpointWithDefaultLocation(),
            CreateCheckpointMetrics());

        harness.ProcessAll();
        harness.FinishProcessing();
        Assert.True(Volatile.Read(ref isAcknowledged));
        Assert.Contains(DelayedCheckpointId, harness.TaskStateManager.Reports.Keys);
    }

    [Fact]
    public void TestOperatorSkipLifeCycleIfFinishedOnRestore()
    {
        var chain = new TestChain();
        chain.Main<string>(
                SimpleOperatorFactory.Of<string>(new TestFinishedOnRestoreStreamOperator()),
                StringSerializer.Instance,
                StringSerializer.Instance)
            .Chain<string>(new TestFinishedOnRestoreStreamOperator(), StringSerializer.Instance)
            .Send();
        using StreamTaskMailboxTestHarness<StringTask> harness =
            new StreamTaskTestHarnessBuilder(chain)
            {
                CollectNetworkEvents = true,
                TaskStateManager = new TestTaskStateManager(
                    new JobManagerTaskRestore(1, TaskStateSnapshot.FinishedOnRestore)),
            }
            .AddInput(StringSerializer.Instance, numChannels: 3)
            .Build(environment => new StringTask(environment));

        // Finish the restore, including state initialization and open.
        harness.ProcessAll();

        // Try trigger a checkpoint.
        var checkpointOptions = CheckpointOptions.ForCheckpointWithDefaultLocation();
        harness.Task.TriggerCheckpointOnBarrier(
            new CheckpointMetaData(2, 2), checkpointOptions, CreateCheckpointMetrics());
        WaitForReport(harness, 2);
        // Not in Java: the operators are still finished in the new checkpoint
        Assert.True(harness.TaskStateManager.Reports[2].AcknowledgedState!.IsTaskDeployedAsFinished);

        // Checkpoint notification.
        harness.Task.NotifyCheckpointCompleteAsync(2);
        harness.Task.NotifyCheckpointAbortAsync(3, 2);
        harness.ProcessAll();

        // Finish & close operators.
        harness.ProcessElement(Watermark.MaxWatermark, 0, 0);
        harness.ProcessElement(Watermark.MaxWatermark, 0, 1);
        harness.ProcessElement(Watermark.MaxWatermark, 0, 2);
        harness.WaitForTaskCompletion();
        harness.FinishProcessing();

        Assert.Equal(
            [
                new CheckpointBarrier(2, 2, checkpointOptions),
                Watermark.MaxWatermark,
                new EndOfData(StopMode.Drain),
            ],
            harness.Output);
    }

    // ------------------------------------------------------------------------
    //  Not in Java
    // ------------------------------------------------------------------------

    /// <summary>With checkpoints, a task doesn't end before all its records have been processed and saved in
    /// a checkpoint.</summary>
    /// <param name="allDataProcessed">Whether the next tasks have already processed everything.</param>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TestTaskGoesOnUntilFinalCheckpoint(bool allDataProcessed)
    {
        RunningTask<StringTask> task = CreateBuilder(new EmptyOperator(), withCheckpoints: true)
            .AddInput(StringSerializer.Instance)
            .Run(environment => new StringTask(environment));
        task.WaitUntilRunning();
        task.EndInput();
        task.WaitForInputProcessing();
        if (allDataProcessed)
        {
            NotifyAllDataProcessedAfter(Task.CompletedTask);
        }
        else
        {
            Assert.True(await TriggerCheckpoint(task, 1).OrTimeout());
            await task.Task.NotifyCheckpointCompleteAsync(1).OrTimeout();
        }

        await Task.Delay(ConcurrentEventWaitPeriod);
        Assert.False(task.Completion.IsCompleted);

        if (allDataProcessed)
        {
            Assert.True(await TriggerCheckpoint(task, 1).OrTimeout());
            await task.Task.NotifyCheckpointCompleteAsync(1).OrTimeout();
        }
        else
        {
            NotifyAllDataProcessedAfter(Task.CompletedTask);
        }

        await task.Completion.OrTimeout();
    }

    /// <summary>A checkpoint that had started before the end of the data isn't the final one.</summary>
    [Fact]
    public async Task TestCheckpointBeforeEndOfDataIsNotFinal()
    {
        RunningTask<StringTask> task = CreateBuilder(new EmptyOperator(), withCheckpoints: true)
            .AddInput(StringSerializer.Instance)
            .Run(environment => new StringTask(environment));
        task.WaitUntilRunning();
        NotifyAllDataProcessedAfter(Task.CompletedTask);
        Assert.True(await TriggerCheckpoint(task, 1).OrTimeout());
        task.EndInput();
        task.WaitForInputProcessing();
        await task.Task.NotifyCheckpointCompleteAsync(1).OrTimeout();
        Assert.True(await TriggerCheckpoint(task, 2).OrTimeout());

        await Task.Delay(ConcurrentEventWaitPeriod);
        Assert.False(task.Completion.IsCompleted);

        await task.Task.NotifyCheckpointCompleteAsync(2).OrTimeout();
        await task.Completion.OrTimeout();
    }

    /// <summary>A task doesn't wait for a final checkpoint if the option for this is off.</summary>
    [Fact]
    public void TestCheckpointsAfterTasksFinishAreDisabled()
    {
        using StreamTaskMailboxTestHarness<StringTask> testHarness =
            CreateBuilder(
                    new EmptyOperator(),
                    withCheckpoints: true,
                    config => config.Configuration.Set(
                        CheckpointingOptions.EnableCheckpointsAfterTasksFinish, false))
                .AddInput(StringSerializer.Instance)
                .Build(environment => new StringTask(environment));

        testHarness.WaitForTaskCompletion();
        testHarness.FinishProcessing();
    }

    /// <summary>If a job is stopped with a savepoint, its sources stop first, and the other tasks follow.
    /// The operators aren't finished, because another job goes on with their state.</summary>
    [Fact]
    public void TestStoppedTaskWaitsForSavepoint()
    {
        var isFinished = new SharedReference<List<bool>>([]);
        using StreamTaskMailboxTestHarness<StringTask> testHarness =
            Create(new FinishingOperator(isFinished));
        var savepointBarrier = new CheckpointBarrier(
            5,
            5,
            CheckpointOptions.AlignedNoTimeout(
                SavepointType.Suspend(SavepointFormatType.Canonical),
                CheckpointStorageLocationReference.Default));
        CompleteCheckpoints(testHarness);
        NotifyAllDataProcessedAfter(Task.CompletedTask);

        for (int channel = 0; channel < 3; channel++)
        {
            testHarness.ProcessEvent(savepointBarrier, 0, channel);
        }

        for (int channel = 0; channel < 3; channel++)
        {
            testHarness.ProcessEvent(new EndOfData(StopMode.NoDrain), 0, channel);
            testHarness.ProcessEvent(EndOfPartitionEvent.Instance, 0, channel);
        }

        testHarness.FinishProcessing();
        Assert.Empty(isFinished.Value);
        Assert.Equal(5, testHarness.TaskStateManager.NotifiedCompletedCheckpointId);
        Assert.False(testHarness.TaskStateManager.Reports[5].AcknowledgedState?.IsTaskFinished ?? false);
        // the barrier and the event with the end of data
        AssertNumberOfQueuedBuffers(2);
    }

    // ------------------------------------------------------------------------
    //  Utilities
    // ------------------------------------------------------------------------

    private StreamTaskMailboxTestHarness<StringTask> Create(
        AbstractStreamOperator<string> @operator, bool withCheckpoints = true) =>
        CreateBuilder(@operator, withCheckpoints)
            .AddInput(StringSerializer.Instance, numChannels: 3)
            .Build(environment => new StringTask(environment));

    /// <summary>Describes a task that sends its records to the partitions of this test.</summary>
    private StreamTaskTestHarnessBuilder CreateBuilder(
        AbstractStreamOperator<string> @operator, bool withCheckpoints, Action<StreamConfig>? configure = null)
    {
        var jobConfiguration = new Configuration();
        if (withCheckpoints)
        {
            jobConfiguration.Set(CheckpointingOptions.CheckpointingInterval, TimeSpan.FromSeconds(1));
        }

        var chain = new TestChain();
        chain.Main(@operator, StringSerializer.Instance).Send().Send();
        return new StreamTaskTestHarnessBuilder(chain)
            {
                JobConfiguration = jobConfiguration,
                Configure = configure,
            }
            .SetOutput(0, _partitions[0])
            .SetOutput(1, _partitions[1]);
    }

    private static CheckpointMetricsBuilder CreateCheckpointMetrics() =>
        new CheckpointMetricsBuilder().SetBytesProcessedDuringAlignment(0).SetAlignmentDurationNanos(0);

    /// <summary>Tells the task that a checkpoint is complete as soon as it has reported it.</summary>
    /// <param name="testHarness">The task.</param>
    /// <param name="checkpointIds">The checkpoints. If there are none, all checkpoints are complete.</param>
    private static void CompleteCheckpoints(
        StreamTaskMailboxTestHarness<StringTask> testHarness, params long[] checkpointIds) =>
        testHarness.TaskStateManager.OnReported = checkpointId =>
        {
            if (checkpointIds.Length == 0 || checkpointIds.Contains(checkpointId))
            {
                testHarness.Task.NotifyCheckpointCompleteAsync(checkpointId);
            }
        };

    private static Task<bool> TriggerCheckpoint<TTask>(
        StreamTaskMailboxTestHarness<TTask> testHarness, long checkpointId, CheckpointOptions? options = null)
        where TTask : StreamTask => TriggerCheckpoint(testHarness.Task, checkpointId, options);

    private static Task<bool> TriggerCheckpoint(RunningTask<StringTask> task, long checkpointId) =>
        TriggerCheckpoint(task.Task, checkpointId, null);

    private static Task<bool> TriggerCheckpoint(
        StreamTask task, long checkpointId, CheckpointOptions? options) =>
        task.TriggerCheckpointAsync(
            new CheckpointMetaData(checkpointId, checkpointId * 1000),
            options ?? CheckpointOptions.ForCheckpointWithDefaultLocation());

    private static void ProcessMailTillCheckpointSucceeds(
        StreamTaskMailboxTestHarness<StringTask> testHarness, long checkpointId, CheckpointOptions options)
    {
        Task<bool> checkpointFuture = TriggerCheckpoint(testHarness, checkpointId, options);
        testHarness.ProcessUntil(() => checkpointFuture.IsCompleted);
        WaitForReport(testHarness, checkpointId);
    }

    /// <summary>Waits until a checkpoint is reported. Checkpoints at almost the same time may be reported in
    /// any order.</summary>
    private static void WaitForReport(StreamTaskTestHarness testHarness, long checkpointId) =>
        Assert.True(
            SpinWait.SpinUntil(() => testHarness.TaskStateManager.Reports.ContainsKey(checkpointId), Limit));

    /// <summary>Notifies the result partitions that all records are processed, after something else has
    /// happened.</summary>
    private void NotifyAllDataProcessedAfter(Task future) =>
        future.ContinueWith(
            _ => Array.ForEach(_partitions, partition => partition.OnSubpartitionAllDataProcessed(0)),
            TaskScheduler.Default);

    /// <summary>Checks how many events each partition has got from the task after its restoration.</summary>
    private void AssertNumberOfQueuedBuffers(int expected) =>
        // PORT NOTE: The first event in every partition says that there are no records from a checkpoint.
        // Java's test helpers leave it out, unlike the classes that they stand for.
        Assert.All(
            _partitions, partition => Assert.Equal(1 + expected, partition.GetNumberOfQueuedBuffers()));

    /// <summary>A task without inputs that has nothing to do. Stands in for the task of a source.</summary>
    private sealed class ImmediatelyFinishingTask(IEnvironment environment)
        : StreamTask<string, IStreamOperator<string>>(environment)
    {
        protected override void Init() => InputProcessor = new EmptyInputProcessor();

        private sealed class EmptyInputProcessor : IStreamInputProcessor
        {
            private bool _hasData = true;

            public DataInputStatus ProcessInput()
            {
                DataInputStatus status = _hasData ? DataInputStatus.EndOfData : DataInputStatus.EndOfInput;
                _hasData = false;
                return status;
            }

            public Task GetAvailableFuture() => System.Threading.Tasks.Task.CompletedTask;

            public Task PrepareSnapshot(IChannelStateWriter channelStateWriter, long checkpointId) =>
                System.Threading.Tasks.Task.CompletedTask;

            public void Dispose()
            {
            }
        }
    }

    private class EmptyOperator : AbstractStreamOperator<string>, IOneInputStreamOperator<string, string>
    {
        public void ProcessElement(StreamRecord<string> element)
        {
        }
    }

    private sealed class FinishingOperator(SharedReference<List<bool>> isFinished) : EmptyOperator
    {
        public override void Finish() => isFinished.Value.Add(true);
    }

    private sealed class StatefulOperator : EmptyOperator
    {
        public override void InitializeState(IStateInitializationContext context)
        {
            base.InitializeState(context);
            context.OperatorStateStore.GetUnionListState(
                new ListStateDescriptor<int>("test", IntSerializer.Instance));
        }
    }
}
