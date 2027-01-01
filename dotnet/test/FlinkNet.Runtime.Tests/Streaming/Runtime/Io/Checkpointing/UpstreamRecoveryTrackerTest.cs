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
using FlinkNet.Streaming.Runtime.Io.Checkpointing;
using Xunit;

namespace FlinkNet.Tests.Streaming.Runtime.Io.Checkpointing;

/// <summary>Tests for <see cref="IUpstreamRecoveryTracker"/>. Not in Java, where only tests with a whole
/// input gate cover it.</summary>
public class UpstreamRecoveryTrackerTest
{
    [Fact]
    public void TestResumesAllChannelsOnceAllAreRecovered()
    {
        var gate = new ResumableInputGate();
        IUpstreamRecoveryTracker tracker = IUpstreamRecoveryTracker.ForInputGate(gate);

        tracker.HandleEndOfRecovery(new InputChannelInfo(0, 1));
        Assert.False(tracker.AllChannelsRecovered);
        var exception = Assert.Throws<InvalidOperationException>(
            () => tracker.HandleEndOfRecovery(new InputChannelInfo(0, 1)));
        Assert.Contains("inputChannelIdx=1", exception.Message);
        Assert.Empty(gate.ResumedChannels);

        tracker.HandleEndOfRecovery(new InputChannelInfo(0, 0));
        Assert.True(tracker.AllChannelsRecovered);
        Assert.Equal([0, 1], gate.ResumedChannels);

        // Later events are ignored.
        tracker.HandleEndOfRecovery(new InputChannelInfo(0, 0));
        Assert.True(tracker.AllChannelsRecovered);
        Assert.Equal([0, 1], gate.ResumedChannels);
    }

    [Fact]
    public void TestNoOpTrackerHasNothingToRecover()
    {
        IUpstreamRecoveryTracker.NoOp.HandleEndOfRecovery(new InputChannelInfo(0, 0));
        Assert.True(IUpstreamRecoveryTracker.NoOp.AllChannelsRecovered);
    }

    private sealed class ResumableInputGate() : MockIndexedInputGate(numberOfInputChannels: 2)
    {
        public List<int> ResumedChannels { get; } = [];

        public override void ResumeConsumption(InputChannelInfo channelInfo) =>
            ResumedChannels.Add(channelInfo.InputChannelIdx);
    }
}
