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

using System.Diagnostics;
using FlinkNet.Api.Common.Operators;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Api.Functions;
using FlinkNet.Configuration;
using FlinkNet.Core.Execution;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Checkpoint.Channel;
using FlinkNet.Runtime.Concurrent;
using FlinkNet.Runtime.Execution;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Io.Network.Api.Writer;
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Runtime.Metrics.Groups;
using FlinkNet.Runtime.Plugable;
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.TaskManager;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Runtime.Partitioner;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Streaming.Runtime.Tasks;
using FlinkNet.Streaming.Runtime.Tasks.Mailbox;
using FlinkNet.Tests.Runtime.Io.Network.Partition;
using FlinkNet.Tests.Streaming.Runtime.Io;
using FlinkNet.Tests.Streaming.Util;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Util;
using FlinkNet.Util.Clocks;
using FlinkNet.Util.Concurrent;
using Xunit;
using static FlinkNet.Tests.Streaming.Runtime.Tasks.StreamTaskTest;

namespace FlinkNet.Tests.Streaming.Runtime.Tasks;

using Configuration = FlinkNet.Configuration.Configuration;
using StringTask = OneInputStreamTask<string, string>;

/// <summary>
/// Tests the steps of a <see cref="StreamTask"/> from its start to its clean-up, what it measures in the
/// meantime, and how it reacts to checkpoints that can't be taken.
///
/// <para>Not in Java.</para>
/// </summary>
public class StreamTaskLifeCycleTest
{
    // ------------------------------------------------------------------------
    //  Restoring
    // ------------------------------------------------------------------------

    /// <summary>A task only runs after all its inputs have been restored, and an input only requests its
    /// data after its own restoration.</summary>
    [Fact]
    public void TestRestoreWaitsForInputs()
    {
        RecordingInputGate[] gates = [new(), new()];
        string[] restored = ["set channel state writer", "finish recovery"];
        string[] requested = [.. restored, "request partitions"];
        using StreamTaskMailboxTestHarness<HookedTask> testHarness = CreateBuilderWithGates(gates)
            .BuildUnrestored(environment => new HookedTask(environment)
            {
                OnInit = task =>
                {
                    IMailboxExecutor executor = task.MailboxProcessor.GetMainMailboxExecutor();
                    executor.Execute(
                        () =>
                        {
                            Assert.Equal(restored, gates[0].Calls);
                            Assert.Equal(restored, gates[1].Calls);
                            gates[0].CompleteRestore();
                            executor.Execute(
                                () =>
                                {
                                    Assert.Equal(requested, gates[0].Calls);
                                    Assert.Equal(restored, gates[1].Calls);
                                    Assert.False(task.IsRunning);
                                    gates[1].CompleteRestore();
                                },
                                "complete the restoration of the second gate");
                        },
                        "complete the restoration of the first gate");
                },
                OnProcessInput = (_, controller) => controller.SuspendDefaultAction(),
            });

        testHarness.Task.Restore();

        Assert.True(testHarness.Task.IsRunning);
        while (testHarness.Task.MailboxProcessor.GetMainMailboxExecutor().TryYield())
        {
        }

        Assert.Equal(requested, gates[1].Calls);
    }

    [Fact]
    public void TestRestoreIsInterrupted()
    {
        using StreamTaskMailboxTestHarness<HookedTask> testHarness = CreateBuilderWithGates(new RecordingInputGate())
            .BuildUnrestored(environment => new HookedTask(environment)
            {
                OnInit = task => task.MailboxProcessor.Suspend(),
            });

        var exception = Assert.Throws<InvalidOperationException>(testHarness.Task.Restore);

        Assert.Equal("Mailbox loop interrupted before recovery was finished.", exception.Message);
        Assert.False(testHarness.Task.IsRunning);
        Assert.Equal(
            InitializationStatus.Failed, testHarness.TaskStateManager.ReportedInitializationMetrics!.Status);
    }

    /// <summary>A task that is cancelled while it is restored doesn't start to run.</summary>
    /// <param name="isInputRestored">Whether the inputs are ready at the same time.</param>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void TestCancelDuringRestore(bool isInputRestored)
    {
        var gate = new RecordingInputGate();
        using StreamTaskMailboxTestHarness<HookedTask> testHarness = CreateBuilderWithGates(gate)
            .BuildUnrestored(environment => new HookedTask(environment)
            {
                OnInit = task => task.MailboxProcessor.GetMainMailboxExecutor().Execute(
                    () =>
                    {
                        if (isInputRestored)
                        {
                            gate.CompleteRestore();
                        }

                        task.Cancel();
                    },
                    "cancel"),
            });

        Assert.Throws<CancelTaskException>(testHarness.Task.Restore);

        Assert.False(testHarness.Task.IsRunning);
    }

    /// <summary>After the operators have been created, the task doesn't keep their description.</summary>
    [Fact]
    public void TestInitialConfigurationIsCleared()
    {
        using StreamTaskMailboxTestHarness<StringTask> testHarness = CreateBuilder(new IdentityOperator())
            .BuildUnrestored(environment => new StringTask(environment));
        StreamTask task = testHarness.Task;
        Assert.NotNull(task.Configuration.GetStreamOperatorFactory<IStreamOperatorFactory>());

        task.Restore();

        Assert.Throws<StreamTaskException>(
            () => task.Configuration.GetStreamOperatorFactory<IStreamOperatorFactory>());
    }

    /// <summary>The inputs and outputs learn where they can save records that a barrier has
    /// overtaken.</summary>
    [Fact]
    public void TestOutputsKnowChannelStateWriter()
    {
        var writer = new ChannelStatePartitionWriter();
        using StreamTaskMailboxTestHarness<StringTask> testHarness = CreateBuilder(new IdentityOperator())
            .SetOutput(0, writer)
            .BuildUnrestored(environment => new StringTask(environment));

        Assert.NotNull(writer.ChannelStateWriter);
    }

    // ------------------------------------------------------------------------
    //  Measurements
    // ------------------------------------------------------------------------

    [Fact]
    public async Task TestTimesOfTask()
    {
        const int SleepTime = 20;
        // the clock has a resolution of one millisecond
        const int Tolerance = 2;
        var inputProcessor = new EmptyInputProcessor();
        RunningTask<HookedTask> task = CreateBuilderWithoutInput()
            .Run(environment => new HookedTask(environment)
            {
                OnInit = task =>
                {
                    task.InputProcessor = inputProcessor;
                    Thread.Sleep(SleepTime);
                },
            });
        TaskIOMetricGroup metrics = task.Environment.MetricGroup.IOMetricGroup;
        task.WaitUntilRunning();

        // no mail disturbs the waiting
        Assert.True(SpinWait.SpinUntil(() => metrics.IdleTimeMsPerSecond.IsMeasuring, 60_000));
        long initializationTime = metrics.TaskInitializationDuration;
        long start = Stopwatch.GetTimestamp();
        await Task.Delay(SleepTime);
        // the delay can end some milliseconds too early
        var idleTime = (long)Stopwatch.GetElapsedTime(start).TotalMilliseconds;
        inputProcessor.Finish();
        await task.Completion.OrTimeout();

        Assert.InRange(initializationTime, SleepTime - Tolerance, long.MaxValue);
        Assert.Equal(initializationTime, metrics.TaskInitializationDuration);
        Assert.InRange(metrics.IdleTimeMsPerSecond.Count, idleTime - Tolerance, long.MaxValue);
        Assert.False(metrics.IdleTimeMsPerSecond.IsMeasuring);
        Assert.InRange(metrics.BusyTimePerSecond, 0, 1000);
        Assert.False(double.IsNaN(metrics.AccumulatedBusyTime));
    }

    [Fact]
    public void TestCheckpointStartDelay()
    {
        using StreamTaskMailboxTestHarness<StringTask> testHarness = CreateBuilder(new IdentityOperator())
            .Build(environment => new StringTask(environment));
        testHarness.WaitForTaskCompletion();
        long now = SystemClock.Instance.AbsoluteTimeMillis();

        // the second checkpoint was started by a machine whose clock is fast
        long[] startTimes = [now - 10_000, now + 10_000];
        long[] delays = startTimes.Select((startTime, i) =>
        {
            Task<bool> checkpoint = testHarness.Task.TriggerCheckpointAsync(
                new CheckpointMetaData(i + 1, startTime),
                CheckpointOptions.ForCheckpointWithDefaultLocation());
            RunMailsUntil(testHarness.Task, checkpoint);
            Assert.True(checkpoint.WaitOrTimeout());
            Assert.True(
                SpinWait.SpinUntil(() => testHarness.TaskStateManager.Reports.ContainsKey(i + 1), 60_000));
            return testHarness.TaskStateManager.Reports[i + 1].Metrics.CheckpointStartDelayNanos;
        }).ToArray();

        Assert.InRange(delays[0], 10_000_000_000, 100_000_000_000);
        Assert.Equal(0, delays[1]);
    }

    // ------------------------------------------------------------------------
    //  Outputs
    // ------------------------------------------------------------------------

    /// <summary>The number of key groups comes from the deployment, because it may have changed since the
    /// job was described.</summary>
    [Theory]
    [InlineData(0, 128)]
    [InlineData(32, 32)]
    public void TestPartitionerIsConfigured(int numTargetKeyGroups, int expectedMaxParallelism)
    {
        using IRecordWriterDelegate<SerializationDelegate<StreamElement>> recordWriter = CreateRecordWriter(
            new KeyGroupStreamPartitioner<string, string>(new IdentityKeySelector(), 128),
            new KeyedPartitionWriter(numTargetKeyGroups));

        var writer = Assert.IsType<ChannelSelectorRecordWriter<SerializationDelegate<StreamElement>>>(
            recordWriter.GetRecordWriter(0));
        Assert.Equal(
            expectedMaxParallelism,
            Assert.IsType<KeyGroupStreamPartitioner<string, string>>(writer.ChannelSelector).MaxParallelism);
    }

    /// <summary>Records only go to the least loaded task if this is enabled, if the partitioner allows it,
    /// and if there is a choice.</summary>
    [Theory]
    [InlineData(true, true, 2, true)]
    [InlineData(true, true, 1, false)]
    [InlineData(true, false, 2, false)]
    [InlineData(false, true, 2, false)]
    public void TestAdaptivePartitioner(
        bool isEnabled, bool isRebalanced, int numSubpartitions, bool isExpected)
    {
        var jobConfiguration = new Configuration();
        jobConfiguration.Set(NettyShuffleEnvironmentOptions.AdaptivePartitionerEnabled, isEnabled);

        using IRecordWriterDelegate<SerializationDelegate<StreamElement>> recordWriter = CreateRecordWriter(
            isRebalanced ? new RebalancePartitioner() : new ShufflePartitioner(),
            new TestPartitionWriter(numSubpartitions: numSubpartitions),
            jobConfiguration);

        Assert.Equal(
            isExpected,
            recordWriter.GetRecordWriter(0)
                is AdaptiveLoadBasedRecordWriter<SerializationDelegate<StreamElement>>);
    }

    [Fact]
    public void TestOutputGetsMetrics()
    {
        var writer = new RecordingResultPartitionWriter();

        using IRecordWriterDelegate<SerializationDelegate<StreamElement>> recordWriter =
            CreateRecordWriter(new RebalancePartitioner(), writer);

        Assert.Contains("metrics", writer.Calls);
    }

    private static IRecordWriterDelegate<SerializationDelegate<StreamElement>> CreateRecordWriter(
        StreamPartitioner partitioner, IResultPartitionWriter writer, Configuration? jobConfiguration = null)
    {
        var chain = new TestChain();
        chain.Main(new IdentityOperator(), StringSerializer.Instance).Send(partitioner: partitioner);
        using StreamTaskMailboxTestHarness<StringTask> testHarness = new StreamTaskTestHarnessBuilder(chain)
            .BuildUnrestored(environment => new StringTask(environment));
        return StreamTask.CreateRecordWriterDelegate(
            testHarness.Task.Configuration,
            new TestEnvironment
            {
                AllWriters = [writer],
                JobConfiguration = jobConfiguration ?? new Configuration(),
            });
    }

    // ------------------------------------------------------------------------
    //  Timers
    // ------------------------------------------------------------------------

    /// <summary>The TaskManager learns about a timer that fails, so that it can end the task.</summary>
    /// <param name="inTaskThread">Whether the timer fires in the thread of the task. Otherwise, it fires in
    /// the thread for timers.</param>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task TestTimerFails(bool inTaskThread)
    {
        RunningTask<StringTask> task = CreateBuilder(new FailingTimerOperator(inTaskThread))
            .Run(environment => new StringTask(environment));

        var exception = Assert.IsType<AsynchronousException>(
            await task.Environment.ExternalFailure.OrTimeout());

        Assert.Equal("Caught exception while processing timer.", exception.Message);
        Assert.Equal(
            "test",
            Assert.IsType<IOException>(
                Assert.IsType<TimerException>(exception.InnerException).InnerException).Message);
        task.Task.Cancel();
        await Assert.ThrowsAsync<CancelTaskException>(() => task.Completion.OrTimeout());
    }

    // ------------------------------------------------------------------------
    //  End of the task
    // ------------------------------------------------------------------------

    /// <summary>The JobManager learns that a task has got all its data, but not if the task has been
    /// stopped.</summary>
    [Theory]
    [InlineData(StopMode.Drain)]
    [InlineData(StopMode.NoDrain)]
    public void TestEndOfDataIsReported(StopMode mode)
    {
        var taskManagerActions = new RecordingTaskManagerActions();
        var chain = new TestChain();
        chain.Main(new IdentityOperator(), StringSerializer.Instance).Send();
        using StreamTaskMailboxTestHarness<StringTask> testHarness =
            new StreamTaskTestHarnessBuilder(chain) { TaskManagerActions = taskManagerActions }
                .AddInput(StringSerializer.Instance)
                .Build(environment => new StringTask(environment));

        testHarness.ProcessEvent(new EndOfData(mode));

        Assert.Equal(
            mode == StopMode.Drain ? [testHarness.Environment.ExecutionId] : [],
            taskManagerActions.TasksAtEndOfData);
    }

    /// <summary>When a task closes its operators, nothing can happen in the background any more.</summary>
    [Fact]
    public void TestNothingHappensAfterEnd()
    {
        var calls = new SharedReference<List<string>>([]);
        using StreamTaskMailboxTestHarness<StringTask> testHarness = CreateBuilder(new ClosingOperator(calls))
            .Build(environment => new StringTask(environment));
        testHarness.WaitForTaskCompletion();
        Assert.Empty(calls.Value);

        testHarness.Task.AfterInvoke();

        Assert.Equal(
            ["no timer of the user", "no timer of the system", "no mail", "not running"], calls.Value);
        testHarness.CleanUp();
        Assert.Equal(4, calls.Value.Count);
    }

    /// <summary>The last records are sent even if their buffer isn't full.</summary>
    [Fact]
    public void TestOutputsAreFlushedAtTheEnd()
    {
        var writer = new RecordingResultPartitionWriter();
        using StreamTaskMailboxTestHarness<StringTask> testHarness = CreateBuilder(new IdentityOperator())
            .SetOutput(0, writer)
            .Build(environment => new StringTask(environment));
        testHarness.WaitForTaskCompletion();
        testHarness.Task.MailboxProcessor.GetMainMailboxExecutor().Execute(
            () => testHarness.Task.MainOperator!.ProcessElement(new StreamRecord<string>("last")), "record");

        testHarness.FinishProcessing();

        Assert.Equal(["record for all", "flush all"], writer.Calls.TakeLast(2));
    }

    /// <summary>Without checkpoints after the end of tasks, nobody waits for the background part of a
    /// checkpoint.</summary>
    [Fact]
    public async Task TestTaskDoesNotWaitForCheckpoint()
    {
        var stuck = new StuckFuture();
        var chain = new TestChain();
        chain.Main(new SnapshotOperator(new(() => Snapshot(stuck))), StringSerializer.Instance).Send();
        var jobConfiguration = new Configuration();
        jobConfiguration.Set(CheckpointingOptions.CheckpointingInterval, TimeSpan.FromSeconds(1));
        RunningTask<StringTask> task = new StreamTaskTestHarnessBuilder(chain)
            {
                JobConfiguration = jobConfiguration,
                Configure = config => config.Configuration.Set(
                    CheckpointingOptions.EnableCheckpointsAfterTasksFinish, false),
            }
            .AddInput(StringSerializer.Instance)
            .Run(environment => new StringTask(environment));
        task.WaitUntilRunning();
        Assert.True(await TriggerCheckpoint(task.Task, 1L).OrTimeout());
        await stuck.Started.OrTimeout();

        task.EndInput();
        await task.Completion.OrTimeout();

        Assert.True(stuck.Task.IsCanceled);
        stuck.Release();
    }

    // ------------------------------------------------------------------------
    //  Clean-up
    // ------------------------------------------------------------------------

    /// <summary>After the clean-up of a failed task, all its threads have ended, and it doesn't accept
    /// anything any more.</summary>
    [Fact]
    public async Task TestCleanUpOfFailedTask()
    {
        var stuck = new StuckFuture();
        var interruptible = new InterruptibleFuture();
        var snapshots = new Queue<OperatorSnapshotFutures>([Snapshot(stuck), Snapshot(interruptible)]);
        var inputProcessor = new EmptyInputProcessor();
        var writer = new FlushCountingWriter();
        var chain = new TestChain();
        chain.Main(new SnapshotOperator(new(snapshots.Dequeue)), StringSerializer.Instance)
            .Send(bufferTimeout: 1);
        RunningTask<HookedTask> task = new StreamTaskTestHarnessBuilder(chain)
            .SetOutput(0, writer)
            .Run(environment => new HookedTask(environment)
            {
                OnInit = task => task.InputProcessor = inputProcessor,
            });
        task.WaitUntilRunning();
        IMailboxExecutor executor = task.Task.MailboxProcessor.GetMainMailboxExecutor();
        Assert.True(await TriggerCheckpoint(task.Task, 1L).OrTimeout());
        Assert.True(await TriggerCheckpoint(task.Task, 2L).OrTimeout());
        await stuck.Started.OrTimeout();
        await interruptible.Started.OrTimeout();

        executor.Execute(() => throw new IOException("test"), "failure");
        var exception = await Assert.ThrowsAsync<IOException>(() => task.Completion.OrTimeout());

        Assert.Equal("test", exception.Message);
        Assert.True(inputProcessor.IsDisposed);
        writer.AssertNoMoreFlushes();
        Assert.True(task.Task.TimerService.IsTerminated);
        Assert.True(task.Task.SystemTimerService.IsTerminated);
        void ExecuteMail() => executor.Execute(() => { }, "too late");
        Assert.Throws<ITaskMailbox.MailboxClosedException>(ExecuteMail);
        // the background parts of the checkpoints, even if they don't react to their cancellation
        Assert.True(stuck.Task.IsCanceled);
        await interruptible.Interrupted.OrTimeout();
        stuck.Release();
    }

    // ------------------------------------------------------------------------
    //  Checkpoints that can't be taken
    // ------------------------------------------------------------------------

    [Fact]
    public async Task TestOnlyOneStopWithSavepoint()
    {
        RunningTask<HookedTask> task = CreateBuilderWithoutInput()
            .Run(environment => new HookedTask(environment)
            {
                OnInit = task => task.InputProcessor = new EmptyInputProcessor(),
            });
        task.WaitUntilRunning();
        CheckpointOptions options = CheckpointOptions.AlignedNoTimeout(
            SavepointType.Suspend(SavepointFormatType.Canonical), CheckpointStorageLocationReference.Default);
        Assert.True(
            await task.Task.TriggerCheckpointAsync(new CheckpointMetaData(1L, 1L), options).OrTimeout());

        var exception = await Assert.ThrowsAsync<FlinkException>(
            () => task.Task.TriggerCheckpointAsync(new CheckpointMetaData(2L, 1L), options).OrTimeout());

        Assert.Equal("Could not perform checkpoint 2 for operator Test Task (1/1)#0.", exception.Message);
        Assert.Equal(
            "at most one stop-with-savepoint checkpoint at a time is allowed",
            Assert.IsType<InvalidOperationException>(exception.InnerException).Message);
        Assert.Same(exception, await Assert.ThrowsAsync<FlinkException>(() => task.Completion.OrTimeout()));
    }

    /// <summary>A failure doesn't matter if the task can't take the checkpoint anyway.</summary>
    [Fact]
    public void TestCheckpointFailsBeforeTaskIsRunning()
    {
        Task<bool>? checkpoint = null;
        var writer = new RecordingResultPartitionWriter(eventsFail: true);
        using StreamTaskMailboxTestHarness<HookedTask> testHarness = CreateBuilderWithoutInput()
            .SetOutput(0, writer)
            .Build(environment => new HookedTask(environment)
            {
                OnInit = task =>
                {
                    checkpoint = TriggerCheckpoint(task, 7L);
                    RunMailsUntil(task, checkpoint);
                },
            });

        Assert.False(checkpoint!.WaitOrTimeout());
        Assert.Contains(nameof(CancelCheckpointMarker), writer.Calls);
        Assert.True(testHarness.Task.IsRunning);
    }

    [Fact]
    public void TestCheckpointOnBarrierFails()
    {
        var failure = new SharedReference<Func<Exception>>(() => new CancelTaskException("test"));
        using StreamTaskMailboxTestHarness<StringTask> testHarness = CreateBuilder(
                () => throw failure.Value())
            .Build(environment => new StringTask(environment));

        // this isn't a failure
        var cancellation = Assert.Throws<CancelTaskException>(() => TriggerCheckpointOnBarrier(1L));
        Assert.Equal("test", cancellation.Message);

        using StreamTaskMailboxTestHarness<StringTask> otherHarness = CreateBuilder(
                () => throw new FlinkRuntimeException("test"))
            .Build(environment => new StringTask(environment));
        var exception = Assert.Throws<IOException>(
            () => otherHarness.Task.TriggerCheckpointOnBarrier(
                new CheckpointMetaData(2L, 1L),
                CheckpointOptions.ForCheckpointWithDefaultLocation(),
                CreateCheckpointMetrics()));
        Assert.Equal("Could not perform checkpoint 2 for operator Test Task (1/1)#0.", exception.Message);

        void TriggerCheckpointOnBarrier(long checkpointId) =>
            testHarness.Task.TriggerCheckpointOnBarrier(
                new CheckpointMetaData(checkpointId, 1L),
                CheckpointOptions.ForCheckpointWithDefaultLocation(),
                CreateCheckpointMetrics());
    }

    // ------------------------------------------------------------------------
    //  Test Utilities
    // ------------------------------------------------------------------------

    private static StreamTaskTestHarnessBuilder CreateBuilderWithGates(params RecordingInputGate[] gates)
    {
        var chain = new TestChain();
        chain.Main(new IdentityOperator(), StringSerializer.Instance).Send();
        return new StreamTaskTestHarnessBuilder(chain) { OtherInputGates = gates };
    }

    private static StreamTaskTestHarnessBuilder CreateBuilderWithoutInput() => CreateBuilderWithGates();

    /// <summary>Records what the task does with its input before it reads it.</summary>
    private sealed class RecordingInputGate : MockIndexedInputGate
    {
        private readonly TaskCompletionSource _stateConsumed = new();

        public List<string> Calls { get; } = [];

        public void CompleteRestore() => _stateConsumed.SetResult();

        public override void SetChannelStateWriter(IChannelStateWriter channelStateWriter) =>
            Calls.Add("set channel state writer");

        public override void FinishReadRecoveredState() => Calls.Add("finish recovery");

        public override Task GetStateConsumedFuture() => _stateConsumed.Task;

        public override void RequestPartitions() => Calls.Add("request partitions");
    }

    private sealed class ChannelStatePartitionWriter : MockResultPartitionWriter, IChannelStateHolder
    {
        public IChannelStateWriter? ChannelStateWriter { get; private set; }

        public void SetChannelStateWriter(IChannelStateWriter channelStateWriter) =>
            ChannelStateWriter = channelStateWriter;
    }

    private sealed class KeyedPartitionWriter(int numTargetKeyGroups) : MockResultPartitionWriter
    {
        public override int NumTargetKeyGroups => numTargetKeyGroups;
    }

    private sealed class IdentityKeySelector : IKeySelector<string, string>
    {
        public string GetKey(string value) => value;
    }

    /// <summary>Reacts to an interruption, but not to its cancellation.</summary>
    private sealed class InterruptibleFuture : IRunnableFuture<SnapshotResult<IKeyedStateHandle>>
    {
        private readonly TaskCompletionSource<SnapshotResult<IKeyedStateHandle>> _future = new();

        private readonly TaskCompletionSource _started =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        private readonly TaskCompletionSource _interrupted =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task Started => _started.Task;

        public Task Interrupted => _interrupted.Task;

        public Task<SnapshotResult<IKeyedStateHandle>> Task => _future.Task;

        public void Run()
        {
            _started.TrySetResult();
            try
            {
                Thread.Sleep(Timeout.Infinite);
            }
            catch (ThreadInterruptedException)
            {
                _interrupted.TrySetResult();
                throw;
            }
        }

        public bool Cancel() => _future.TrySetCanceled();
    }

    private sealed class FailingTimerOperator(bool inTaskThread)
        : AbstractStreamOperator<string>, IOneInputStreamOperator<string, string>
    {
        public void ProcessElement(StreamRecord<string> element)
        {
        }

        public override void Open()
        {
            base.Open();
            if (inTaskThread)
            {
                ProcessingTimeService.RegisterTimer(0, _ => throw new IOException("test"));
            }
            else
            {
                ContainingTask.TimerService.RegisterTimer(0, _ => throw new IOException("test"));
            }
        }
    }

    /// <summary>Tells when it is closed what is still possible.</summary>
    private sealed class ClosingOperator(SharedReference<List<string>> calls)
        : AbstractStreamOperator<string>, IOneInputStreamOperator<string, string>
    {
        public void ProcessElement(StreamRecord<string> element)
        {
        }

        public override void Close()
        {
            base.Close();
            CheckTimer(ContainingTask.TimerService, "no timer of the user");
            CheckTimer(ContainingTask.SystemTimerService, "no timer of the system");
            IMailboxExecutor executor = ContainingTask.MailboxExecutorFactory.CreateExecutor(0);
            try
            {
                executor.Execute(() => { }, "mail");
            }
            catch (ITaskMailbox.MailboxClosedException)
            {
                calls.Value.Add("no mail");
            }

            calls.Value.Add(ContainingTask.IsRunning ? "running" : "not running");
        }

        private void CheckTimer(ITimerService timerService, string description)
        {
            if (timerService.RegisterTimer(0, _ => { }) is NeverCompleteFuture)
            {
                calls.Value.Add(description);
            }
        }
    }
}
