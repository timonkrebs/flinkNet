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

using System.Collections.Concurrent;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Core.Execution;
using FlinkNet.Runtime.Checkpoint;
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
using Xunit;

namespace FlinkNet.Tests.Streaming.Runtime.Tasks;

using TaskExtensions = FlinkNet.Tests.TestUtils.TaskExtensions;

/// <summary>Tests that the cached thread pool used by the <see cref="RuntimeTask"/> allows synchronous
/// checkpoints to complete successfully.</summary>
public class SynchronousCheckpointITCase
{
    /// <summary>The different state transitions during a synchronous checkpoint along with their expected
    /// previous state.</summary>
    private enum Event
    {
        TaskIsRunning,
        PreTriggerCheckpoint,
        PreNotifyCheckpointComplete,
        PostNotifyCheckpointComplete,
        PostTriggerCheckpoint,
    }

    [Fact]
    public void TaskDispatcherThreadPoolAllowsForSynchronousCheckpoints()
    {
        // The operator is only here because the configuration of a task needs one.
        var chain = new TestChain();
        chain.Main(new StreamTaskTest.IdentityOperator(), StringSerializer.Instance);
        using NettyShuffleEnvironment shuffleEnvironment = new NettyShuffleEnvironmentBuilder().Build();
        RuntimeTask task = new TestTaskBuilder(shuffleEnvironment)
        {
            Invokable = typeof(SynchronousCheckpointTestingTask),
            TaskConfiguration = chain.CreateTaskConfiguration(),
        }.Build();
        using BlockingCollection<Event> events = SynchronousCheckpointTestingTask.GetEvents(task.ExecutionId);

        task.StartTaskThread();

        Assert.Equal(Event.TaskIsRunning, Take());
        Assert.Empty(events);
        Assert.Equal(ExecutionState.Running, task.ExecutionState);

        task.TriggerCheckpointBarrier(
            42,
            156865867234L,
            new CheckpointOptions(
                SavepointType.Suspend(SavepointFormatType.Canonical),
                CheckpointStorageLocationReference.Default));

        Assert.Equal(Event.PreTriggerCheckpoint, Take());
        Assert.Equal(Event.PostTriggerCheckpoint, Take());
        Assert.Empty(events);

        task.NotifyCheckpointComplete(42);

        Assert.Equal(Event.PreNotifyCheckpointComplete, Take());
        Assert.Equal(Event.PostNotifyCheckpointComplete, Take());
        Assert.Empty(events);

        Assert.Equal(ExecutionState.Running, task.ExecutionState);

        task.CancelExecution();
        task.WaitForEnd();

        Event Take()
        {
            Assert.True(events.TryTake(out Event @event, TaskExtensions.Limit));
            return @event;
        }
    }

    /// <summary>A <see cref="StreamTask"/> which makes sure that the different phases of a synchronous
    /// checkpoint are reflected in the events.</summary>
    private sealed class SynchronousCheckpointTestingTask(IEnvironment environment)
        : StreamTask<string, IStreamOperator<string>>(environment)
    {
        private static readonly ConcurrentDictionary<ExecutionAttemptID, BlockingCollection<Event>>
            AllEvents = [];

        /// <summary>Flag to emit the first event only once.</summary>
        private bool _isStarted;

        private BlockingCollection<Event> Events => GetEvents(Environment.ExecutionId);

        public static BlockingCollection<Event> GetEvents(ExecutionAttemptID executionId) =>
            AllEvents.GetOrAdd(executionId, _ => []);

        protected override void Init()
        {
        }

        protected override void ProcessInput(MailboxDefaultAction.IController controller)
        {
            if (!_isStarted)
            {
                _isStarted = true;
                Events.Add(Event.TaskIsRunning);
            }
            controller.SuspendDefaultAction();
            if (IsCanceled)
            {
                MailboxProcessor.Suspend();
            }
        }

        public override Task<bool> TriggerCheckpointAsync(
            CheckpointMetaData checkpointMetaData, CheckpointOptions checkpointOptions)
        {
            Events.Add(Event.PreTriggerCheckpoint);
            Task<bool> result = base.TriggerCheckpointAsync(checkpointMetaData, checkpointOptions);
            Events.Add(Event.PostTriggerCheckpoint);
            return result;
        }

        public override Task NotifyCheckpointCompleteAsync(long checkpointId)
        {
            Events.Add(Event.PreNotifyCheckpointComplete);
            Task result = base.NotifyCheckpointCompleteAsync(checkpointId);
            Events.Add(Event.PostNotifyCheckpointComplete);
            return result;
        }

        public override Task NotifyCheckpointAbortAsync(
            long checkpointId, long latestCompletedCheckpointId) => Task.CompletedTask;

        public override void TriggerCheckpointOnBarrier(
            CheckpointMetaData checkpointMetaData,
            CheckpointOptions checkpointOptions,
            CheckpointMetricsBuilder checkpointMetrics) =>
            throw new NotSupportedException("Should not be called");

        public override void AbortCheckpointOnBarrier(long checkpointId, CheckpointException cause) =>
            throw new NotSupportedException("Should not be called");
    }
}
