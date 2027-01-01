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
using FlinkNet.Core.Execution;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Execution;
using FlinkNet.Runtime.State;
using FlinkNet.Streaming.Runtime.Tasks;
using FlinkNet.Tests.Streaming.Util;
using FlinkNet.Tests.TestUtils;
using Xunit;

namespace FlinkNet.Tests.Streaming.Runtime.Tasks;

using StringTask = OneInputStreamTask<string, string>;

/// <summary>Tests the synchronous checkpoint execution at the <see cref="StreamTask"/>.</summary>
public class SynchronousCheckpointTest
{
    [Fact]
    public async Task CancelShouldAlsoCancelPendingSynchronousCheckpoint()
    {
        RunningTask<StringTask> task = RunTask();
        await LaunchSynchronousSavepoint(task);

        task.Task.Cancel();

        await Assert.ThrowsAsync<CancelTaskException>(() => task.Completion.OrTimeout());
        Assert.True(task.Task.IsCanceled);
    }

    /// <summary>Not in Java: the task only ends after the savepoint is complete, and the end of its input
    /// doesn't change this.</summary>
    [Fact]
    public async Task TestTaskWaitsForSavepoint()
    {
        RunningTask<StringTask> task = RunTask();
        await LaunchSynchronousSavepoint(task);
        task.EndInput(emitEndOfData: false);

        await Task.Delay(50);
        Assert.False(task.Completion.IsCompleted);
        // other checkpoints don't matter
        await task.Task.NotifyCheckpointCompleteAsync(41).OrTimeout();
        await task.Task.NotifyCheckpointAbortAsync(41, 0).OrTimeout();
        await Task.Delay(50);
        Assert.False(task.Completion.IsCompleted);

        await task.Task.NotifyCheckpointCompleteAsync(42).OrTimeout();
        await task.Completion.OrTimeout();
    }

    private static RunningTask<StringTask> RunTask()
    {
        var chain = new TestChain();
        chain.Main(new TestBoundedOneInputStreamOperator(), StringSerializer.Instance).Send();
        RunningTask<StringTask> task = new StreamTaskTestHarnessBuilder(chain)
            .AddInput(StringSerializer.Instance)
            .Run(environment => new StringTask(environment));
        task.WaitUntilRunning();
        return task;
    }

    private static async Task LaunchSynchronousSavepoint(RunningTask<StringTask> task)
    {
        Assert.True(
            await task.Task.TriggerCheckpointAsync(
                    new CheckpointMetaData(42, 0),
                    new CheckpointOptions(
                        SavepointType.Suspend(SavepointFormatType.Canonical),
                        CheckpointStorageLocationReference.Default))
                .OrTimeout());
        Assert.Equal(42, task.Task.SynchronousSavepointId);
    }
}
