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

using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Checkpoint.Channel;
using FlinkNet.Runtime.Io.Network.Api;

namespace FlinkNet.Streaming.Runtime.Io.Checkpointing;

/// <summary>
/// Represents a state in a state machine of processing a checkpoint. There are 4 base states:
///
/// <list type="bullet">
/// <item><description>Waiting for an aligned barrier</description></item>
/// <item><description>Collecting aligned barriers</description></item>
/// <item><description>Waiting for an unaligned barrier</description></item>
/// <item><description>Collecting unaligned barriers</description></item>
/// </list>
///
/// <para>Additionally depending on the configuration we can switch between aligned and unaligned
/// actions.</para>
///
/// <para>Each method returns the next state. A <see cref="CheckpointException"/> aborts the
/// checkpoint.</para>
/// </summary>
internal interface IBarrierHandlerState
{
    IBarrierHandlerState AlignedCheckpointTimeout(
        IController controller, CheckpointBarrier checkpointBarrier);

    IBarrierHandlerState AnnouncementReceived(
        IController controller, InputChannelInfo channelInfo, int sequenceNumber);

    IBarrierHandlerState BarrierReceived(
        IController controller,
        InputChannelInfo channelInfo,
        CheckpointBarrier checkpointBarrier,
        bool markChannelBlocked);

    IBarrierHandlerState Abort(long cancelledId);

    IBarrierHandlerState EndOfPartitionReceived(IController controller, InputChannelInfo channelInfo);

    /// <summary>An entry point for communication between <see cref="IBarrierHandlerState"/> and
    /// <see cref="SingleCheckpointBarrierHandler"/>.</summary>
    internal interface IController
    {
        bool AllBarriersReceived { get; }

        CheckpointBarrier? PendingCheckpointBarrier { get; }

        void TriggerGlobalCheckpoint(CheckpointBarrier checkpointBarrier);

        /// <exception cref="CheckpointException">If the checkpoint cannot be started.</exception>
        void InitInputsCheckpoint(CheckpointBarrier checkpointBarrier);

        bool IsTimedOut(CheckpointBarrier barrier);
    }
}
