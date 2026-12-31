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

using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Execution;
using FlinkNet.Runtime.Io.Network;
using FlinkNet.Runtime.TaskManager;
using FlinkNet.Tests.Runtime.Io.Network;
using FlinkNet.Tests.TestUtils;
using Xunit;

namespace FlinkNet.Tests.Runtime.TaskManager;

/// <summary>Testing asynchronous call of <see cref="RuntimeTask"/>.</summary>
public class TaskAsyncCallTest
{
    /// <summary>Number of expected checkpoints.</summary>
    private const int NumCalls = 1000;

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void TestCheckpointCallsInOrder(bool completesCheckpoints)
    {
        List<string> calls = [];
        // Triggered when all checkpoints have been triggered
        using var triggerLatch = new ManualResetEventSlim();
        InvokableBehavior behavior = null!;
        behavior = new InvokableBehavior
        {
            // wait forever (until canceled)
            OnInvoke = _ => behavior.Block(),
            OnTriggerCheckpoint = metaData =>
            {
                calls.Add($"trigger {metaData.CheckpointId}");
                if (metaData.CheckpointId == NumCalls)
                {
                    triggerLatch.Set();
                }

                return Task.FromResult(true);
            },
            OnNotification = calls.Add,
        };
        using NettyShuffleEnvironment shuffleEnvironment = new NettyShuffleEnvironmentBuilder().Build();
        RuntimeTask task = new TestTaskBuilder(shuffleEnvironment) { Behavior = behavior }.Build();
        task.StartTaskThread();
        behavior.WaitUntilReached();

        for (int i = 1; i <= NumCalls; i++)
        {
            task.TriggerCheckpointBarrier(
                i, 156865867234L, CheckpointOptions.ForCheckpointWithDefaultLocation());
            if (completesCheckpoints)
            {
                task.NotifyCheckpointComplete(i);
            }
        }

        triggerLatch.WaitOrTimeout();
        Assert.False(task.IsCanceledOrFailed);
        Assert.Equal(ExecutionState.Running, task.ExecutionState);
        task.CancelExecution();
        task.WaitForEnd();
        Assert.Equal(
            Enumerable.Range(1, NumCalls).SelectMany<int, string>(
                i => completesCheckpoints ? [$"trigger {i}", $"complete {i}"] : [$"trigger {i}"]),
            calls);
    }
}
