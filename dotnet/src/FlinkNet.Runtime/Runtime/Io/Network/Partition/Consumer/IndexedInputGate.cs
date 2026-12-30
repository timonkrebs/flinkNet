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

using FlinkNet.Runtime.Checkpoint.Channel;
using FlinkNet.Runtime.Io.Network.Api;

namespace FlinkNet.Runtime.Io.Network.Partition.Consumer;

/// <summary>An <see cref="InputGate"/> with a specific index.</summary>
public abstract class IndexedInputGate : InputGate, ICheckpointableInput
{
    /// <summary>The index of this input gate.</summary>
    public abstract int GateIndex { get; }

    /// <summary>Returns the list of channels that have not received
    /// <see cref="EndOfPartitionEvent"/>.</summary>
    public abstract IReadOnlyList<InputChannelInfo> GetUnfinishedChannels();

    public virtual void CheckpointStarted(CheckpointBarrier barrier)
    {
        for (int index = 0; index < NumberOfInputChannels; index++)
        {
            GetChannel(index).CheckpointStarted(barrier);
        }
    }

    public virtual void CheckpointStopped(long cancelledCheckpointId)
    {
        for (int index = 0; index < NumberOfInputChannels; index++)
        {
            GetChannel(index).CheckpointStopped(cancelledCheckpointId);
        }
    }

    public int InputGateIndex => GateIndex;

    public virtual void BlockConsumption(InputChannelInfo channelInfo)
    {
        // Unused. Network stack is blocking consumption automatically by revoking credits.
    }

    public virtual void ConvertToPriorityEvent(int channelIndex, int sequenceNumber) =>
        GetChannel(channelIndex).ConvertToPriorityEvent(sequenceNumber);

    /// <summary>The type of this input channel's consumed result partition.</summary>
    public abstract ResultPartitionType ConsumedPartitionType { get; }

    public abstract void TriggerDebloating();

    /// <summary>Whether unaligned checkpointing during recovery is enabled.</summary>
    public abstract bool IsCheckpointingDuringRecoveryEnabled { get; set; }
}
