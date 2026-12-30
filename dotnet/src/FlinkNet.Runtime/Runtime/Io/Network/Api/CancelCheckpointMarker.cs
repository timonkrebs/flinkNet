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

using FlinkNet.Runtime.Event;

namespace FlinkNet.Runtime.Io.Network.Api;

/// <summary>
/// The CancelCheckpointMarker travels through the data streams, similar to the
/// <see cref="CheckpointBarrier"/>, but signals that a certain checkpoint should be canceled. Any in-progress
/// alignment for that checkpoint needs to be canceled and regular processing should be resumed.
/// </summary>
/// <param name="checkpointId">The id of the checkpoint to be canceled.</param>
public sealed class CancelCheckpointMarker(long checkpointId) : RuntimeEvent
{
    /// <summary>The id of the checkpoint to be canceled.</summary>
    public long CheckpointId { get; } = checkpointId;

    public override bool Equals(object? obj) =>
        obj is CancelCheckpointMarker that && CheckpointId == that.CheckpointId;

    public override int GetHashCode() => CheckpointId.GetHashCode();

    public override string ToString() =>
        FormattableString.Invariant($"CancelCheckpointMarker {CheckpointId}");
}
