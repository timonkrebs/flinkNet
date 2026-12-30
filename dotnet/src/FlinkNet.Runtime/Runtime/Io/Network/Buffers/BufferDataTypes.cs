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
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;

namespace FlinkNet.Runtime.Io.Network.Buffers;

/// <summary>The properties of the <see cref="BufferDataType"/>s.</summary>
public static class BufferDataTypes
{
    /// <summary>Whether the buffer has records.</summary>
    public static bool IsBuffer(this BufferDataType dataType) =>
        dataType is BufferDataType.DataBuffer or BufferDataType.DataBufferWithClearEnd;

    /// <summary>Whether the buffer has an event.</summary>
    public static bool IsEvent(this BufferDataType dataType) =>
        dataType != BufferDataType.None && !dataType.IsBuffer();

    /// <summary>Whether the event overtakes the buffers in front of it.</summary>
    public static bool HasPriority(this BufferDataType dataType) =>
        dataType == BufferDataType.PrioritizedEventBuffer;

    /// <summary>Whether the sender has to wait after this event until the receiver resumes the
    /// consumption.</summary>
    public static bool IsBlockingUpstream(this BufferDataType dataType) =>
        dataType
            is BufferDataType.AlignedCheckpointBarrier
                or BufferDataType.TimeoutableAlignedCheckpointBarrier
                or BufferDataType.RecoveryCompletion
                or BufferDataType.AlignedWatermarkEvent;

    /// <summary>
    /// If buffer (currently only Events are supported in that case) requires announcement, it's arrival in
    /// the <c>RemoteInputChannel</c> will be announced, by a special announcement message. Announcement
    /// messages are <see cref="BufferDataType.PrioritizedEventBuffer"/> processed out of order. It allows
    /// readers of the input to react sooner on arrival of such Events, before it will be able to be processed
    /// normally.
    /// </summary>
    public static bool RequiresAnnouncement(this BufferDataType dataType) =>
        dataType == BufferDataType.TimeoutableAlignedCheckpointBarrier;

    /// <summary>Whether the last record of the buffer can continue in the next buffer.</summary>
    public static bool IsPartialRecord(this BufferDataType dataType) => dataType == BufferDataType.DataBuffer;

    /// <summary>Returns the type of the buffer for an event.</summary>
    public static BufferDataType GetDataType(AbstractEvent @event, bool hasPriority)
    {
        if (hasPriority)
        {
            return BufferDataType.PrioritizedEventBuffer;
        }

        return @event switch
        {
            EndOfOutputChannelStateEvent => BufferDataType.RecoveryCompletion,
            EndOfData => BufferDataType.EndOfData,
            EndOfPartitionEvent => BufferDataType.EndOfPartition,
            WatermarkEvent { IsAligned: true } => BufferDataType.AlignedWatermarkEvent,
            WatermarkEvent => BufferDataType.UnalignedWatermarkEvent,
            CheckpointBarrier { CheckpointOptions: { NeedsAlignment: true, IsTimeoutable: true } } =>
                BufferDataType.TimeoutableAlignedCheckpointBarrier,
            CheckpointBarrier { CheckpointOptions.NeedsAlignment: true } =>
                BufferDataType.AlignedCheckpointBarrier,
            _ => BufferDataType.EventBuffer,
        };
    }
}
