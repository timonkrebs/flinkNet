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

using System.Globalization;
using FlinkNet.Util.Clocks;

namespace FlinkNet.Runtime.Checkpoint;

/// <summary>Encapsulates all the meta data for a checkpoint.</summary>
/// <param name="CheckpointId">The ID of the checkpoint.</param>
/// <param name="Timestamp">The timestamp of the checkpoint triggering.</param>
/// <param name="ReceiveTimestamp">The timestamp of the checkpoint receiving by this subtask.</param>
public sealed record CheckpointMetaData(long CheckpointId, long Timestamp, long ReceiveTimestamp)
{
    /// <summary>The meta data of a checkpoint that this subtask receives now.</summary>
    /// <param name="checkpointId">The ID of the checkpoint.</param>
    /// <param name="timestamp">The timestamp of the checkpoint triggering.</param>
    public CheckpointMetaData(long checkpointId, long timestamp)
        : this(checkpointId, timestamp, SystemClock.Instance.AbsoluteTimeMillis())
    {
    }

    public override string ToString() =>
        string.Create(
            CultureInfo.InvariantCulture,
            $"CheckpointMetaData{{checkpointId={CheckpointId}, receiveTimestamp={ReceiveTimestamp}, "
                + $"timestamp={Timestamp}}}");
}
