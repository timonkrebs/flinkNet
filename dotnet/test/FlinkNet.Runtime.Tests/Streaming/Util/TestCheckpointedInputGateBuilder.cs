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

using FlinkNet.Api.Common.Operators;
using FlinkNet.Runtime.Checkpoint.Channel;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Streaming.Runtime.Io.Checkpointing;
using FlinkNet.Tests.Runtime.Checkpoint.Channel;
using FlinkNet.Tests.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Tests.Streaming.Runtime.Io.Checkpointing;
using FlinkNet.Tests.TestUtils;

namespace FlinkNet.Tests.Streaming.Util;

/// <summary>A builder that creates a <see cref="CheckpointedInputGate"/> for testing.</summary>
/// <param name="numChannels">The number of channels of the gate.</param>
/// <param name="barrierHandlerFactory">What creates the handler of the barriers.</param>
public sealed class TestCheckpointedInputGateBuilder(
    int numChannels, TestBarrierHandlerFactory barrierHandlerFactory)
{
    /// <summary>The channels that behave as if they got their data from the network. All others are of type
    /// <see cref="TestInputChannel"/>.</summary>
    public Func<int, bool> IsRemote { get; init; } = _ => false;

    /// <summary>What executes the mails. By default, they are executed at once.</summary>
    public IMailboxExecutor MailboxExecutor { get; init; } = new SyncMailboxExecutor();

    public IChannelStateWriter ChannelStateWriter { get; init; } = new RecordingChannelStateWriter();

    public CheckpointedInputGate Build()
    {
        SingleInputGate gate = new SingleInputGateBuilder { NumberOfChannels = numChannels }.Build();
        gate.SetInputChannels(
            [.. Enumerable.Range(0, numChannels).Select(index => IsRemote(index)
                ? new RemoteTestInputChannel(gate, index, ChannelStateWriter)
                : (InputChannel)new TestInputChannel(
                    gate, index, reuseLastReturnBuffer: false, notifyChannelNonEmpty: true))]);

        return new CheckpointedInputGate(
            gate, barrierHandlerFactory.Create(gate, ChannelStateWriter), MailboxExecutor);
    }
}
