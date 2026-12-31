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

/// <summary>Actions to be taken when processing aligned checkpoints.</summary>
/// <param name="state">The channels that are blocked.</param>
internal abstract class AbstractAlignedBarrierHandlerState(ChannelState state) : IBarrierHandlerState
{
    protected ChannelState State { get; } = state;

    public IBarrierHandlerState AlignedCheckpointTimeout(
        IBarrierHandlerState.IController controller, CheckpointBarrier checkpointBarrier) =>
        throw new InvalidOperationException("Alignment should not be timed out if we are not alternating.");

    public IBarrierHandlerState AnnouncementReceived(
        IBarrierHandlerState.IController controller, InputChannelInfo channelInfo, int sequenceNumber) =>
        this;

    public IBarrierHandlerState BarrierReceived(
        IBarrierHandlerState.IController controller,
        InputChannelInfo channelInfo,
        CheckpointBarrier checkpointBarrier,
        bool markChannelBlocked)
    {
        if (checkpointBarrier.CheckpointOptions.IsUnalignedCheckpoint)
        {
            throw new InvalidOperationException(
                $"Unaligned checkpoints are not enabled, but got {checkpointBarrier}.");
        }

        if (markChannelBlocked)
        {
            State.BlockChannel(channelInfo);
        }

        return controller.AllBarriersReceived
            ? TriggerGlobalCheckpoint(controller, checkpointBarrier)
            : ConvertAfterBarrierReceived(State);
    }

    protected WaitingForFirstBarrier TriggerGlobalCheckpoint(
        IBarrierHandlerState.IController controller, CheckpointBarrier checkpointBarrier)
    {
        controller.TriggerGlobalCheckpoint(checkpointBarrier);
        State.UnblockAllChannels();
        return new WaitingForFirstBarrier(State.Inputs);
    }

    protected abstract IBarrierHandlerState ConvertAfterBarrierReceived(ChannelState state);

    public abstract IBarrierHandlerState EndOfPartitionReceived(
        IBarrierHandlerState.IController controller, InputChannelInfo channelInfo);

    public IBarrierHandlerState Abort(long cancelledId)
    {
        State.UnblockAllChannels();
        return new WaitingForFirstBarrier(State.Inputs);
    }
}
