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
using FlinkNet.Runtime.Checkpoint.Channel;
using FlinkNet.Runtime.State;
using FlinkNet.Streaming.Runtime.Tasks;

namespace FlinkNet.Tests.Streaming.Runtime.Tasks;

/// <summary>A coordinator that only tells the writer of channel state about checkpoints.</summary>
public sealed class TestSubtaskCheckpointCoordinator(IChannelStateWriter channelStateWriter)
    : ISubtaskCheckpointCoordinator
{
    public static TestSubtaskCheckpointCoordinator Instance { get; } = new(IChannelStateWriter.NoOp);

    public IChannelStateWriter ChannelStateWriter => channelStateWriter;

    public Action<long, CheckpointOptions> OnInitInputsCheckpoint { get; init; } = channelStateWriter.Start;

    public ICheckpointStorageWorkerView CheckpointStorage =>
        throw new NotSupportedException("No test needs the storage.");

    public void InitInputsCheckpoint(long id, CheckpointOptions checkpointOptions) =>
        OnInitInputsCheckpoint(id, checkpointOptions);

    public void AbortCheckpointOnBarrier(
        long checkpointId, CheckpointException cause, OperatorChain operatorChain) =>
        channelStateWriter.Abort(checkpointId, cause, cleanup: true);

    public void CheckpointState(
        CheckpointMetaData checkpointMetaData,
        CheckpointOptions checkpointOptions,
        CheckpointMetricsBuilder checkpointMetrics,
        OperatorChain operatorChain,
        bool isTaskFinished,
        Func<bool> isRunning)
    {
    }

    public void NotifyCheckpointComplete(long checkpointId, OperatorChain operatorChain, Func<bool> isRunning)
    {
    }

    public void NotifyCheckpointAborted(long checkpointId, OperatorChain operatorChain, Func<bool> isRunning)
    {
    }

    public void NotifyCheckpointSubsumed(long checkpointId, OperatorChain operatorChain, Func<bool> isRunning)
    {
    }

    public void WaitForPendingCheckpoints()
    {
    }

    public void Cancel()
    {
    }

    public void Dispose()
    {
    }
}
