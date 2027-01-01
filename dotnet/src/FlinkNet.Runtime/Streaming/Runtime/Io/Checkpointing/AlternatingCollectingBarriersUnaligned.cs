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

/// <summary>We either timed out or started unaligned. We have seen at least one barrier and we are waiting
/// for the remaining barriers.</summary>
/// <param name="alternating">Whether the next checkpoint starts aligned.</param>
/// <param name="channelState">The channels that are blocked or have announced a barrier.</param>
internal sealed class AlternatingCollectingBarriersUnaligned(bool alternating, ChannelState channelState)
    : IBarrierHandlerState
{
    // ignore already processing unaligned checkpoints
    public IBarrierHandlerState AlignedCheckpointTimeout(
        IBarrierHandlerState.IController controller, CheckpointBarrier checkpointBarrier) => this;

    public IBarrierHandlerState AnnouncementReceived(
        IBarrierHandlerState.IController controller, InputChannelInfo channelInfo, int sequenceNumber)
    {
        channelState.PrioritizeAnnouncement(channelInfo, sequenceNumber);
        return this;
    }

    public IBarrierHandlerState BarrierReceived(
        IBarrierHandlerState.IController controller,
        InputChannelInfo channelInfo,
        CheckpointBarrier checkpointBarrier,
        bool markChannelBlocked)
    {
        // we received an out of order aligned barrier, we should book keep this channel as blocked, as it is
        // being blocked by the credit-based network
        if (markChannelBlocked && !checkpointBarrier.CheckpointOptions.IsUnalignedCheckpoint)
        {
            channelState.BlockChannel(channelInfo);
        }

        return controller.AllBarriersReceived ? FinishCheckpoint(checkpointBarrier.Id) : this;
    }

    public IBarrierHandlerState Abort(long cancelledId) => FinishCheckpoint(cancelledId);

    public IBarrierHandlerState EndOfPartitionReceived(
        IBarrierHandlerState.IController controller, InputChannelInfo channelInfo)
    {
        channelState.ChannelFinished(channelInfo);
        return controller.AllBarriersReceived
            ? FinishCheckpoint(
                controller.PendingCheckpointBarrier?.Id
                    ?? throw new InvalidOperationException(
                        "At least one barrier received in unaligned collecting barrier state."))
            : this;
    }

    private IBarrierHandlerState FinishCheckpoint(long cancelledId)
    {
        foreach (ICheckpointableInput input in channelState.Inputs)
        {
            input.CheckpointStopped(cancelledId);
        }

        return AlternatingWaitingForFirstBarrierUnaligned.WaitForNextCheckpoint(alternating, channelState);
    }
}
