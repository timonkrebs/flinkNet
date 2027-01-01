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
using FlinkNet.Runtime.JobGraphs.Tasks;

namespace FlinkNet.Tests.Streaming.Runtime.Io.Checkpointing;

/// <summary>A task that ignores the checkpoints that its inputs start.</summary>
public class TestCheckpointableTask : ICheckpointableTask
{
    public virtual void TriggerCheckpointOnBarrier(
        CheckpointMetaData checkpointMetaData,
        CheckpointOptions checkpointOptions,
        CheckpointMetricsBuilder checkpointMetrics)
    {
    }

    public virtual void AbortCheckpointOnBarrier(long checkpointId, CheckpointException cause)
    {
    }

    public Task<bool> TriggerCheckpointAsync(
        CheckpointMetaData checkpointMetaData, CheckpointOptions checkpointOptions) =>
        throw new NotSupportedException("should never be called");

    public Task NotifyCheckpointCompleteAsync(long checkpointId) =>
        throw new NotSupportedException("should never be called");

    public Task NotifyCheckpointAbortAsync(long checkpointId, long latestCompletedCheckpointId) =>
        throw new NotSupportedException("should never be called");

    public Task NotifyCheckpointSubsumedAsync(long checkpointId) =>
        throw new NotSupportedException("should never be called");
}
