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

using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Concurrent;
using FlinkNet.Runtime.Execution;
using FlinkNet.Runtime.ExecutionGraphs;
using FlinkNet.Runtime.Io.Network;
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.TaskManager;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Runtime.Tasks;
using FlinkNet.Streaming.Runtime.Tasks.Mailbox;
using FlinkNet.Tests.Runtime.Io.Network;
using FlinkNet.Tests.Runtime.TaskManager;
using FlinkNet.Tests.Streaming.Util;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Streaming.Runtime.Tasks;

using TaskExtensions = FlinkNet.Tests.TestUtils.TaskExtensions;

/// <summary>Tests for the StreamTask termination.</summary>
public class StreamTaskTerminationTest
{
    /// <summary>
    /// FLINK-6833
    ///
    /// <para>Tests that a finished stream task cannot be failed by an asynchronous checkpointing operation
    /// after the stream task has stopped running.</para>
    /// </summary>
    [Fact]
    public void TestConcurrentAsyncCheckpointCannotFailFinishedStreamTask()
    {
        // the task has reached the place at which it waits as soon as it runs, and goes on as soon as the
        // checkpoint has started
        var behavior = new InvokableBehavior();
        using var inCleanUp = new ManualResetEventSlim();
        var chain = new TestChain();
        chain.Main(new StreamTaskTest.IdentityOperator(), StringSerializer.Instance)
            .With(config => config.SetStateBackend(new OperatorSnapshotStateBackend(new(
                () => new FutureTask<SnapshotResult<IOperatorStateHandle>>(FailAfterEndOfTask)))));
        var checkpointResponder = new TestCheckpointResponder();
        using NettyShuffleEnvironment shuffleEnvironment = new NettyShuffleEnvironmentBuilder().Build();
        RuntimeTask task = new TestTaskBuilder(shuffleEnvironment)
        {
            Invokable = typeof(BlockingStreamTask),
            TaskConfiguration = chain.CreateTaskConfiguration(),
            CheckpointResponder = checkpointResponder,
            Behavior = behavior,
        }.Build();
        BlockingStreamTask.OnCleanUp[task.ExecutionId] = inCleanUp.Set;

        task.StartTaskThread();
        // wait until the stream task started running
        behavior.WaitUntilReached();

        // trigger a checkpoint
        task.TriggerCheckpointBarrier(0, 0, CheckpointOptions.ForCheckpointWithDefaultLocation());

        // wait until the task has completed execution
        task.WaitForEnd();

        // check that no failure occurred, and that we have entered the finished state
        Assert.Equal((ExecutionState.Finished, null), (task.ExecutionState, task.FailureCause));
        Assert.Empty(checkpointResponder.Acknowledged);

        SnapshotResult<IOperatorStateHandle> FailAfterEndOfTask()
        {
            // notify that we have started the asynchronous checkpointed operation
            behavior.Continue.Set();

            // wait until we have reached the clean-up of the task
            while (!inCleanUp.IsSet)
            {
                try
                {
                    inCleanUp.Wait();
                }
                catch (ThreadInterruptedException)
                {
                    // the task has stopped its threads
                }
            }

            // now throw exception to fail the async checkpointing operation if it has not already been
            // cancelled by the StreamTask in the meantime
            throw new FlinkException("Checkpointing operation failed");
        }
    }

    /// <summary>Blocking stream task which waits on and triggers a set of one shot latches to establish a
    /// certain interleaving with a concurrently running checkpoint operation.</summary>
    private sealed class BlockingStreamTask(IEnvironment environment)
        : StreamTask<string, IStreamOperator<string>>(environment)
    {
        public static readonly Dictionary<ExecutionAttemptID, Action> OnCleanUp = [];

        protected override void Init()
        {
        }

        protected override void ProcessInput(MailboxDefaultAction.IController controller)
        {
            InvokableBehavior behavior = InvokableBehavior.Get(Environment.ExecutionId);
            behavior.Reach();

            // wait until we have started an asynchronous checkpoint
            if (IsCanceled || behavior.Continue.IsSet)
            {
                controller.SuspendDefaultAction();
                MailboxProcessor.Suspend();
            }
        }

        protected override void CleanUpInternal()
        {
            // notify the asynchronous checkpoint operation that we have reached the cleanup stage --> the
            // task has been stopped
            OnCleanUp[Environment.ExecutionId]();

            // wait until all async checkpoint threads are terminated, so that no more exceptions can be
            // reported
            Assert.True(SpinWait.SpinUntil(
                () => AsyncOperationsThreadPool.NumThreads == 0, TaskExtensions.Limit));
        }
    }
}
