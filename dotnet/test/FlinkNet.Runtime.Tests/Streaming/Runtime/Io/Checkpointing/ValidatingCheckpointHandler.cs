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
using Xunit;

namespace FlinkNet.Tests.Streaming.Runtime.Io.Checkpointing;

/// <summary>The invokable handler used for triggering checkpoint and validation.</summary>
/// <param name="nextExpectedCheckpointId">The id that the next checkpoint must have, or -1 for any.</param>
public class ValidatingCheckpointHandler(long nextExpectedCheckpointId = -1L) : TestCheckpointableTask
{
    public long NextExpectedCheckpointId { get; set; } = nextExpectedCheckpointId;

    public CheckpointFailureReason? CheckpointFailureReason { get; private set; }

    public long LastCanceledCheckpointId { get; private set; } = -1L;

    public List<long> AbortedCheckpoints { get; } = [];

    public int AbortedCheckpointCounter => AbortedCheckpoints.Count;

    public List<long> TriggeredCheckpoints { get; } = [];

    public int TriggeredCheckpointCounter => TriggeredCheckpoints.Count;

    public List<CheckpointOptions> TriggeredCheckpointOptions { get; } = [];

    public Task<long>? LastAlignmentDurationNanos { get; private set; }

    public Task<long>? LastBytesProcessedDuringAlignment { get; private set; }

    public override void TriggerCheckpointOnBarrier(
        CheckpointMetaData checkpointMetaData,
        CheckpointOptions checkpointOptions,
        CheckpointMetricsBuilder checkpointMetrics)
    {
        if (NextExpectedCheckpointId != -1L)
        {
            Assert.Equal(NextExpectedCheckpointId, checkpointMetaData.CheckpointId);
        }

        Assert.True(checkpointMetaData.Timestamp > 0);

        NextExpectedCheckpointId = checkpointMetaData.CheckpointId + 1;
        LastAlignmentDurationNanos = checkpointMetrics.GetAlignmentDurationNanos();
        LastBytesProcessedDuringAlignment = checkpointMetrics.GetBytesProcessedDuringAlignment();
        if (!checkpointOptions.IsUnalignedCheckpoint)
        {
            Assert.True(LastAlignmentDurationNanos.IsCompletedSuccessfully);
            Assert.True(LastBytesProcessedDuringAlignment.IsCompletedSuccessfully);
        }

        TriggeredCheckpoints.Add(checkpointMetaData.CheckpointId);
        TriggeredCheckpointOptions.Add(checkpointOptions);
    }

    public override void AbortCheckpointOnBarrier(long checkpointId, CheckpointException cause)
    {
        LastCanceledCheckpointId = checkpointId;
        CheckpointFailureReason = cause.CheckpointFailureReason;
        AbortedCheckpoints.Add(checkpointId);
    }
}
