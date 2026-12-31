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

namespace FlinkNet.Streaming.Runtime.Io.Checkpointing;

/// <summary>We are performing aligned checkpoints. We have seen at least a single aligned barrier.</summary>
/// <param name="state">The channels that are blocked.</param>
internal sealed class CollectingBarriers(ChannelState state) : AbstractAlignedBarrierHandlerState(state)
{
    protected override IBarrierHandlerState ConvertAfterBarrierReceived(ChannelState state) => this;

    public override IBarrierHandlerState EndOfPartitionReceived(
        IBarrierHandlerState.IController controller, InputChannelInfo channelInfo)
    {
        State.ChannelFinished(channelInfo);
        return controller.AllBarriersReceived
            ? TriggerGlobalCheckpoint(
                controller,
                controller.PendingCheckpointBarrier
                    ?? throw new InvalidOperationException(
                        "At least one barrier received in collecting barrier state."))
            : this;
    }
}
