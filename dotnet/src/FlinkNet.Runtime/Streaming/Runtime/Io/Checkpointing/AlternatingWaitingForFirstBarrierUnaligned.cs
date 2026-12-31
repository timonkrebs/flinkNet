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

/// <summary>We either timed out before seeing any barriers or started unaligned. We might've seen some
/// announcements if we started aligned.</summary>
/// <param name="alternating">Whether the next checkpoint starts aligned.</param>
/// <param name="channelState">The channels that are blocked or have announced a barrier.</param>
internal sealed class AlternatingWaitingForFirstBarrierUnaligned(bool alternating, ChannelState channelState)
    : IBarrierHandlerState
{
    /// <summary>The state in which the handler waits for the next checkpoint.</summary>
    /// <param name="alternating">Whether the next checkpoint starts aligned.</param>
    /// <param name="channelState">The channels that are blocked or have announced a barrier.</param>
    internal static IBarrierHandlerState WaitForNextCheckpoint(bool alternating, ChannelState channelState)
    {
        channelState.UnblockAllChannels();
        return alternating
            ? new AlternatingWaitingForFirstBarrier(channelState.EmptyState())
            : new AlternatingWaitingForFirstBarrierUnaligned(alternating: false, channelState.EmptyState());
    }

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

        CheckpointBarrier unalignedBarrier = checkpointBarrier.AsUnaligned();
        controller.InitInputsCheckpoint(unalignedBarrier);
        foreach (ICheckpointableInput input in channelState.Inputs)
        {
            input.CheckpointStarted(unalignedBarrier);
        }

        controller.TriggerGlobalCheckpoint(unalignedBarrier);
        if (controller.AllBarriersReceived)
        {
            foreach (ICheckpointableInput input in channelState.Inputs)
            {
                input.CheckpointStopped(unalignedBarrier.Id);
            }

            return WaitForNextCheckpoint(alternating, channelState);
        }

        return new AlternatingCollectingBarriersUnaligned(alternating, channelState);
    }

    public IBarrierHandlerState Abort(long cancelledId) => WaitForNextCheckpoint(alternating, channelState);

    public IBarrierHandlerState EndOfPartitionReceived(
        IBarrierHandlerState.IController controller, InputChannelInfo channelInfo)
    {
        channelState.ChannelFinished(channelInfo);

        // Do nothing since we have no pending checkpoint.
        return this;
    }
}
