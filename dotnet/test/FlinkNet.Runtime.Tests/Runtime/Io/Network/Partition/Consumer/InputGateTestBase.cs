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

using FlinkNet.Runtime.Io;
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using Xunit;

namespace FlinkNet.Tests.Runtime.Io.Network.Partition.Consumer;

/// <summary>Test base for <see cref="InputGate"/>.</summary>
public abstract class InputGateTestBase
{
    /// <summary>The index of the next gate.</summary>
    protected int GateIndex { get; set; }

    protected static void CheckIsAvailable(
        InputGate inputGateToTest,
        SingleInputGate inputGateToNotify,
        TestInputChannel inputChannelWithNewData)
    {
        Assert.False(inputGateToTest.GetAvailableFuture().IsCompleted);
        Assert.Null(inputGateToTest.PollNext());

        Task future = inputGateToTest.GetAvailableFuture();

        Assert.False(inputGateToTest.GetAvailableFuture().IsCompleted);
        Assert.Null(inputGateToTest.PollNext());

        Assert.Equal(future, inputGateToTest.GetAvailableFuture());

        inputChannelWithNewData.ReadBuffer();
        inputGateToNotify.NotifyChannelNonEmpty(inputChannelWithNewData);

        Assert.True(future.IsCompleted);
        Assert.Same(IAvailabilityProvider.Available, inputGateToTest.GetAvailableFuture());
    }

    protected static void CheckIsAvailableAfterFinished(InputGate inputGateToTest, Action endOfPartitionEvent)
    {
        Task available = inputGateToTest.GetAvailableFuture();
        Assert.False(available.IsCompleted);
        Assert.Null(inputGateToTest.PollNext());

        endOfPartitionEvent();

        Assert.NotNull(inputGateToTest.PollNext()); // EndOfPartitionEvent

        Assert.True(available.IsCompleted);
        Assert.Same(IAvailabilityProvider.Available, inputGateToTest.GetAvailableFuture());
    }

    protected SingleInputGate CreateInputGate(int numberOfInputChannels = 2)
    {
        SingleInputGate inputGate = new SingleInputGateBuilder
        {
            NumberOfChannels = numberOfInputChannels,
            GateIndex = GateIndex++,
        }.Build();

        Assert.Equal(ResultPartitionType.Pipelined, inputGate.ConsumedPartitionType);
        return inputGate;
    }

    /// <summary>Reads the next buffer or event, and compares it with the expected values.</summary>
    protected static void VerifyBufferOrEvent(
        InputGate inputGate, bool expectedIsBuffer, int expectedChannelIndex, bool expectedMoreAvailable)
    {
        BufferOrEvent? bufferOrEvent = inputGate.GetNext();
        Assert.NotNull(bufferOrEvent);
        Assert.Equal(expectedIsBuffer, bufferOrEvent.IsBuffer);
        Assert.Equal(inputGate.GetChannel(expectedChannelIndex).ChannelInfo, bufferOrEvent.ChannelInfo);
        Assert.Equal(expectedMoreAvailable, bufferOrEvent.MoreAvailable);
        if (!expectedMoreAvailable)
        {
            Assert.Null(inputGate.PollNext());
        }
    }
}
