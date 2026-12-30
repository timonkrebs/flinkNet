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
using FlinkNet.Runtime.Event;

namespace FlinkNet.Runtime.Io.Network.Api;

/// <summary>
/// Checkpoint barriers are used to align checkpoints throughout the streaming topology. The barriers are
/// emitted by the sources when instructed to do so by the JobManager. When operators receive a
/// CheckpointBarrier on one of its inputs, it knows that this is the point between the pre-checkpoint and
/// post-checkpoint data.
///
/// <para>Once an operator has received a checkpoint barrier from all its input channels, it knows that a
/// certain checkpoint is complete. It can trigger the operator specific checkpoint behavior and broadcast the
/// barrier to downstream operators.</para>
///
/// <para>Depending on the semantic guarantees, may hold off post-checkpoint data until the checkpoint is
/// complete (exactly once).</para>
///
/// <para>The checkpoint barrier IDs are strictly monotonous increasing.</para>
/// </summary>
public sealed class CheckpointBarrier : RuntimeEvent
{
    public CheckpointBarrier(long id, long timestamp, CheckpointOptions checkpointOptions)
    {
        ArgumentNullException.ThrowIfNull(checkpointOptions);
        Id = id;
        Timestamp = timestamp;
        CheckpointOptions = checkpointOptions;
    }

    public long Id { get; }

    public long Timestamp { get; }

    public CheckpointOptions CheckpointOptions { get; }

    public bool IsCheckpoint => !CheckpointOptions.CheckpointType.IsSavepoint;

    public CheckpointBarrier WithOptions(CheckpointOptions checkpointOptions) =>
        CheckpointOptions == checkpointOptions
            ? this
            : new CheckpointBarrier(Id, Timestamp, checkpointOptions);

    public CheckpointBarrier AsUnaligned() =>
        CheckpointOptions.IsUnalignedCheckpoint
            ? this
            : new CheckpointBarrier(Id, Timestamp, CheckpointOptions.ToUnaligned());

    public override bool Equals(object? obj) =>
        obj is CheckpointBarrier that
            && Id == that.Id
            && Timestamp == that.Timestamp
            && CheckpointOptions.Equals(that.CheckpointOptions);

    public override int GetHashCode() => HashCode.Combine(Id, Timestamp);

    public override string ToString() =>
        FormattableString.Invariant($"CheckpointBarrier {Id} @ {Timestamp} Options: {CheckpointOptions}");
}
