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

/// <summary>We are performing aligned checkpoints with time out. We have not seen any barriers
/// yet.</summary>
/// <param name="state">The channels that are blocked or have announced a barrier.</param>
internal sealed class AlternatingWaitingForFirstBarrier(ChannelState state)
    : AbstractAlternatingAlignedBarrierHandlerState(state)
{
    public override IBarrierHandlerState AlignedCheckpointTimeout(
        IBarrierHandlerState.IController controller, CheckpointBarrier checkpointBarrier)
    {
        State.PrioritizeAllAnnouncements();
        return new AlternatingWaitingForFirstBarrierUnaligned(alternating: true, State);
    }

    public override IBarrierHandlerState EndOfPartitionReceived(
        IBarrierHandlerState.IController controller, InputChannelInfo channelInfo)
    {
        State.ChannelFinished(channelInfo);

        // Do nothing since we have no pending checkpoint.
        return this;
    }

    protected override IBarrierHandlerState TransitionAfterBarrierReceived(ChannelState state) =>
        new AlternatingCollectingBarriers(state);
}
