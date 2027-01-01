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

using FlinkNet.Annotations;
using FlinkNet.Runtime.Checkpoint.Channel;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;

namespace FlinkNet.Streaming.Runtime.Io.Checkpointing;

/// <summary>Tracks status of upstream channels while they recover.</summary>
[Internal]
[VisibleForTesting]
public interface IUpstreamRecoveryTracker
{
    public static readonly IUpstreamRecoveryTracker NoOp = new NoOpUpstreamRecoveryTracker();

    void HandleEndOfRecovery(InputChannelInfo channelInfo);

    bool AllChannelsRecovered { get; }

    static IUpstreamRecoveryTracker ForInputGate(InputGate inputGate) =>
        new UpstreamRecoveryTrackerImpl(inputGate);

    private sealed class NoOpUpstreamRecoveryTracker : IUpstreamRecoveryTracker
    {
        public void HandleEndOfRecovery(InputChannelInfo channelInfo)
        {
        }

        public bool AllChannelsRecovered => true;
    }
}

/// <summary>Resumes the channels of a gate as soon as all of them have recovered.</summary>
internal sealed class UpstreamRecoveryTrackerImpl(InputGate inputGate) : IUpstreamRecoveryTracker
{
    private readonly HashSet<InputChannelInfo> _restoredChannels = [];

    private int _numUnrestoredChannels = inputGate.NumberOfInputChannels;

    public bool AllChannelsRecovered => _numUnrestoredChannels == 0;

    public void HandleEndOfRecovery(InputChannelInfo channelInfo)
    {
        if (AllChannelsRecovered)
        {
            return;
        }

        if (!_restoredChannels.Add(channelInfo))
        {
            throw new InvalidOperationException($"already restored: {channelInfo}");
        }

        _numUnrestoredChannels--;
        if (AllChannelsRecovered)
        {
            foreach (InputChannelInfo inputChannelInfo in inputGate.GetChannelInfos())
            {
                inputGate.ResumeConsumption(inputChannelInfo);
            }

            _restoredChannels.Clear();
        }
    }
}
