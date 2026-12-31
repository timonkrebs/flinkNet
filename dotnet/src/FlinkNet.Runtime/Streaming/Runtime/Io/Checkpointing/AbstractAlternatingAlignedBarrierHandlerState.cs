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

namespace FlinkNet.Streaming.Runtime.Io.Checkpointing;

/// <summary>Actions to be taken when processing aligned checkpoints and possibly switching to unaligned
/// checkpoints.</summary>
/// <param name="state">The channels that are blocked or have announced a barrier.</param>
internal abstract class AbstractAlternatingAlignedBarrierHandlerState(ChannelState state)
    : IBarrierHandlerState
{
    protected ChannelState State { get; } = state;

    public abstract IBarrierHandlerState AlignedCheckpointTimeout(
        IBarrierHandlerState.IController controller, CheckpointBarrier checkpointBarrier);

    public IBarrierHandlerState AnnouncementReceived(
        IBarrierHandlerState.IController controller, InputChannelInfo channelInfo, int sequenceNumber)
    {
        State.AddSeenAnnouncement(channelInfo, sequenceNumber);
        return this;
    }

    public IBarrierHandlerState BarrierReceived(
        IBarrierHandlerState.IController controller,
        InputChannelInfo channelInfo,
        CheckpointBarrier checkpointBarrier,
        bool markChannelBlocked)
    {
        if (checkpointBarrier.CheckpointOptions.IsUnalignedCheckpoint)
        {
            return AlignedCheckpointTimeout(controller, checkpointBarrier)
                .BarrierReceived(controller, channelInfo, checkpointBarrier, markChannelBlocked);
        }

        State.RemoveSeenAnnouncement(channelInfo);

        if (markChannelBlocked)
        {
            State.BlockChannel(channelInfo);
        }

        if (controller.AllBarriersReceived)
        {
            controller.InitInputsCheckpoint(checkpointBarrier);
            controller.TriggerGlobalCheckpoint(checkpointBarrier);
            return FinishCheckpoint();
        }
        else if (controller.IsTimedOut(checkpointBarrier))
        {
            return AlignedCheckpointTimeout(controller, checkpointBarrier)
                .BarrierReceived(
                    controller, channelInfo, checkpointBarrier.AsUnaligned(), markChannelBlocked);
        }

        return TransitionAfterBarrierReceived(State);
    }

    protected abstract IBarrierHandlerState TransitionAfterBarrierReceived(ChannelState state);

    public abstract IBarrierHandlerState EndOfPartitionReceived(
        IBarrierHandlerState.IController controller, InputChannelInfo channelInfo);

    public IBarrierHandlerState Abort(long cancelledId) => FinishCheckpoint();

    protected IBarrierHandlerState FinishCheckpoint()
    {
        State.UnblockAllChannels();
        return new AlternatingWaitingForFirstBarrier(State.EmptyState());
    }
}
