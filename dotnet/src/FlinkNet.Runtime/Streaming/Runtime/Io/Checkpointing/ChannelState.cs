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
using FlinkNet.Runtime.Io.Network.Partition.Consumer;

namespace FlinkNet.Streaming.Runtime.Io.Checkpointing;

/// <summary>A controller for keeping track of channels state in
/// <see cref="AbstractAlignedBarrierHandlerState"/> and
/// <see cref="AbstractAlternatingAlignedBarrierHandlerState"/>.</summary>
/// <param name="inputs">The inputs, in the order of their index.</param>
internal sealed class ChannelState(ICheckpointableInput[] inputs)
{
    /// <summary>The channels of which we have processed the announcement of a barrier, but not yet the
    /// barrier.</summary>
    private readonly Dictionary<InputChannelInfo, int> _sequenceNumberInAnnouncedChannels = [];

    /// <summary>The channels of which we have already processed the barrier.</summary>
    private readonly HashSet<InputChannelInfo> _blockedChannels = [];

    public ICheckpointableInput[] Inputs => inputs;

    public void BlockChannel(InputChannelInfo channelInfo)
    {
        inputs[channelInfo.GateIdx].BlockConsumption(channelInfo);
        _blockedChannels.Add(channelInfo);
    }

    public void ChannelFinished(InputChannelInfo channelInfo)
    {
        _blockedChannels.Remove(channelInfo);
        _sequenceNumberInAnnouncedChannels.Remove(channelInfo);
    }

    public void PrioritizeAllAnnouncements()
    {
        foreach ((InputChannelInfo channelInfo, int sequenceNumber) in _sequenceNumberInAnnouncedChannels)
        {
            PrioritizeAnnouncement(channelInfo, sequenceNumber);
        }

        _sequenceNumberInAnnouncedChannels.Clear();
    }

    /// <summary>Lets an announced barrier overtake the data before it.</summary>
    public void PrioritizeAnnouncement(InputChannelInfo channelInfo, int sequenceNumber) =>
        inputs[channelInfo.GateIdx].ConvertToPriorityEvent(channelInfo.InputChannelIdx, sequenceNumber);

    public void UnblockAllChannels()
    {
        foreach (InputChannelInfo blockedChannel in _blockedChannels)
        {
            inputs[blockedChannel.GateIdx].ResumeConsumption(blockedChannel);
        }

        _blockedChannels.Clear();
    }

    public void AddSeenAnnouncement(InputChannelInfo channelInfo, int sequenceNumber) =>
        _sequenceNumberInAnnouncedChannels[channelInfo] = sequenceNumber;

    public void RemoveSeenAnnouncement(InputChannelInfo channelInfo) =>
        _sequenceNumberInAnnouncedChannels.Remove(channelInfo);

    public ChannelState EmptyState()
    {
        if (_blockedChannels.Count > 0)
        {
            throw new InvalidOperationException(
                "We should not reset to an empty state if there are blocked channels: "
                    + string.Join(", ", _blockedChannels));
        }

        _sequenceNumberInAnnouncedChannels.Clear();
        return this;
    }
}
