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
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Concurrent;
using FlinkNet.Runtime.Execution;
using FlinkNet.Runtime.Io.Network;
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.State.Memory;
using FlinkNet.Runtime.TaskManager;
using FlinkNet.Streaming.Api.Graph;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Streaming.Runtime.Tasks;
using FlinkNet.Streaming.Runtime.Tasks.Mailbox;
using FlinkNet.Tests.Runtime.Io.Network;
using FlinkNet.Tests.Runtime.TaskManager;
using FlinkNet.Tests.Streaming.Util;
using FlinkNet.Tests.TestUtils;
using Xunit;

namespace FlinkNet.Tests.Streaming.Runtime.Tasks;

using TaskExtensions = FlinkNet.Tests.TestUtils.TaskExtensions;

/// <summary>
/// This test checks that task checkpoints that block and do not react to thread interrupts. It also checks
/// correct working of different policies how tasks deal with checkpoint failures (fail task, decline
/// checkpoint and continue).
/// </summary>
public sealed class TaskCheckpointingBehaviourTest : IDisposable
{
    private const long CheckpointId = 11;

    private readonly NettyShuffleEnvironment _shuffleEnvironment =
        new NettyShuffleEnvironmentBuilder().Build();

    private readonly TestCheckpointResponder _checkpointResponder = new();

    public void Dispose() => _shuffleEnvironment.Dispose();

    [Fact]
    public void TestDeclineOnCheckpointErrorInSyncPart()
    {
        var failure = new IOException("Sync part snapshot exception.");
        RuntimeTask task = CreateTask(
            new StreamTaskTest.IdentityOperator(),
            config => config.SetStateBackend(new OperatorSnapshotStateBackend(new(() => throw failure))));

        task.StartTaskThread();
        task.WaitForEnd();

        Assert.Equal(ExecutionState.Failed, task.ExecutionState);
        Assert.Same(failure, task.FailureCause!.GetBaseException());
    }

    [Fact]
    public void TestDeclineOnCheckpointErrorInAsyncPart()
    {
        var failure = new IOException("Async part snapshot exception.");
        RuntimeTask task = CreateTask(
            new StreamTaskTest.IdentityOperator(),
            config => config.SetStateBackend(new OperatorSnapshotStateBackend(new(
                () => new FutureTask<SnapshotResult<IOperatorStateHandle>>(() => throw failure)))));

        task.StartTaskThread();
        Assert.True(SpinWait.SpinUntil(() => !_checkpointResponder.Declined.IsEmpty, TaskExtensions.Limit));

        TestCheckpointResponder.Decline decline = Assert.Single(_checkpointResponder.Declined);
        Assert.Equal(CheckpointId, decline.CheckpointId);
        Assert.Same(failure, decline.Cause.GetBaseException());
        Assert.Equal(ExecutionState.Running, task.ExecutionState);

        task.CancelExecution();
        task.WaitForEnd();
        Assert.Equal((ExecutionState.Canceled, null), (task.ExecutionState, task.FailureCause));
        Assert.Empty(_checkpointResponder.Acknowledged);
    }

    [Fact]
    public void TestBlockingNonInterruptibleCheckpoint()
    {
        var inCheckpoint = new SharedReference<ManualResetEventSlim>(new ManualResetEventSlim());
        RuntimeTask task = CreateTask(
            new RawStateOperator(inCheckpoint),
            config => config.SetCheckpointStorage(new LockingCheckpointStorage()));

        // start the task and wait until it is in "checkpoint"
        task.StartTaskThread();
        inCheckpoint.Value.WaitOrTimeout();

        // cancel the task and wait. unless cancellation properly closes the streams, this will never
        // terminate
        task.CancelExecution();
        task.WaitForEnd();

        Assert.Equal((ExecutionState.Canceled, null), (task.ExecutionState, task.FailureCause));
    }

    // ------------------------------------------------------------------------
    //  Utilities
    // ------------------------------------------------------------------------

    private RuntimeTask CreateTask(IStreamOperator<string> @operator, Action<StreamConfig> configure)
    {
        var chain = new TestChain();
        chain.Main(@operator, StringSerializer.Instance).With(configure);
        return new TestTaskBuilder(_shuffleEnvironment)
        {
            Invokable = typeof(CheckpointingTask),
            TaskConfiguration = chain.CreateTaskConfiguration(),
            CheckpointResponder = _checkpointResponder,
        }.Build();
    }

    /// <summary>Stream task that simply triggers a checkpoint.</summary>
    private sealed class CheckpointingTask(IEnvironment environment)
        : StreamTask<string, IStreamOperator<string>>(environment)
    {
        protected override void Init()
        {
        }

        protected override void ProcessInput(MailboxDefaultAction.IController controller)
        {
            TriggerCheckpointOnBarrier(
                new CheckpointMetaData(CheckpointId, 1),
                CheckpointOptions.ForCheckpointWithDefaultLocation(),
                new CheckpointMetricsBuilder());

            while (IsRunning)
            {
                Thread.Sleep(1);
            }

            controller.SuspendDefaultAction();
            MailboxProcessor.Suspend();
        }
    }

    /// <summary>Writes its own state to a stream.</summary>
    private sealed class RawStateOperator(SharedReference<ManualResetEventSlim> inCheckpoint)
        : AbstractStreamOperator<string>, IOneInputStreamOperator<string, string>
    {
        public void ProcessElement(StreamRecord<string> element) => throw new NotSupportedException();

        public override void SnapshotState(IStateSnapshotContext context)
        {
            OperatorStateCheckpointOutputStream stream = context.GetRawOperatorStateOutput();

            inCheckpoint.Value.Set();

            // this should lock
            stream.WriteByte(1);
        }
    }

    private sealed class LockingCheckpointStorage : ICheckpointStorage
    {
        public ICompletedCheckpointStorageLocation ResolveCheckpoint(string externalPointer) =>
            throw new NotSupportedException();

        public ICheckpointStorageAccess CreateCheckpointStorage(JobID jobId) => new StorageAccess(jobId);

        private sealed class StorageAccess(JobID jobId)
            : MemoryBackendCheckpointStorageAccess(jobId, null, null, true, int.MaxValue),
                ICheckpointStreamFactory
        {
            public override ICheckpointStreamFactory ResolveCheckpointStorageLocation(
                long checkpointId, CheckpointStorageLocationReference reference) => this;

            public CheckpointStateOutputStream CreateCheckpointStateOutputStream(
                CheckpointedStateScope scope) => new LockingOutputStream();
        }
    }

    /// <summary>A stream that waits until it is closed.</summary>
    private sealed class LockingOutputStream : CheckpointStateOutputStream
    {
        private readonly ManualResetEventSlim _isClosed = new();

        public override IStreamStateHandle CloseAndGetHandle() => throw new NotSupportedException();

        public override void Write(ReadOnlySpan<byte> buffer)
        {
            // this needs to not react to interrupts until the handle is closed
            while (true)
            {
                try
                {
                    _isClosed.Wait();
                    return;
                }
                catch (ThreadInterruptedException)
                {
                    // go on waiting
                }
            }
        }

        public override long GetPos() => 0;

        public override void Flush()
        {
        }

        public override void Sync()
        {
        }

        protected override void Dispose(bool disposing)
        {
            _isClosed.Set();
            base.Dispose(disposing);
        }
    }
}
