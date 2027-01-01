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
using FlinkNet.Runtime.Io.Network.Partition.Consumer;

namespace FlinkNet.Streaming.Runtime.Io.Checkpointing;

/// <summary>We are performing aligned checkpoints with time out. We have seen at least a single aligned
/// barrier.</summary>
/// <param name="state">The channels that are blocked or have announced a barrier.</param>
internal sealed class AlternatingCollectingBarriers(ChannelState state)
    : AbstractAlternatingAlignedBarrierHandlerState(state)
{
    public override IBarrierHandlerState AlignedCheckpointTimeout(
        IBarrierHandlerState.IController controller, CheckpointBarrier checkpointBarrier)
    {
        State.PrioritizeAllAnnouncements();
        CheckpointBarrier unalignedBarrier = checkpointBarrier.AsUnaligned();
        controller.InitInputsCheckpoint(unalignedBarrier);
        foreach (ICheckpointableInput input in State.Inputs)
        {
            input.CheckpointStarted(unalignedBarrier);
        }

        controller.TriggerGlobalCheckpoint(unalignedBarrier);
        return new AlternatingCollectingBarriersUnaligned(alternating: true, State);
    }

    public override IBarrierHandlerState EndOfPartitionReceived(
        IBarrierHandlerState.IController controller, InputChannelInfo channelInfo)
    {
        State.ChannelFinished(channelInfo);

        CheckpointBarrier pendingCheckpointBarrier = controller.PendingCheckpointBarrier
            ?? throw new InvalidOperationException(
                "At least one barrier received in collecting barrier state.");
        if (pendingCheckpointBarrier.CheckpointOptions.IsUnalignedCheckpoint)
        {
            throw new InvalidOperationException(
                "Pending checkpoint barrier should be aligned in collecting aligned barrier state.");
        }

        if (controller.AllBarriersReceived)
        {
            controller.InitInputsCheckpoint(pendingCheckpointBarrier);
            controller.TriggerGlobalCheckpoint(pendingCheckpointBarrier);
            return FinishCheckpoint();
        }
        else if (controller.IsTimedOut(pendingCheckpointBarrier))
        {
            return AlignedCheckpointTimeout(controller, pendingCheckpointBarrier)
                .EndOfPartitionReceived(controller, channelInfo);
        }

        return this;
    }

    protected override IBarrierHandlerState TransitionAfterBarrierReceived(ChannelState state) => this;
}
