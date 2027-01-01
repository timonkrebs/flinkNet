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
using FlinkNet.Runtime.Event;
using FlinkNet.Runtime.Io;
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;

namespace FlinkNet.Tests.Streaming.Runtime.Io;

/// <summary>Mock <see cref="IndexedInputGate"/> without data.</summary>
/// <param name="gateIndex">The index of the gate.</param>
/// <param name="numberOfInputChannels">The number of its channels.</param>
public class MockIndexedInputGate(int gateIndex = 0, int numberOfInputChannels = 1) : IndexedInputGate
{
    public override int GateIndex => gateIndex;

    public override int NumberOfInputChannels => numberOfInputChannels;

    public override bool IsFinished => false;

    public override ResultPartitionType ConsumedPartitionType => ResultPartitionType.Pipelined;

    public override bool IsCheckpointingDuringRecoveryEnabled { get; set; }

    public override void Setup()
    {
    }

    public override void RequestPartitions()
    {
    }

    public override Task GetStateConsumedFuture() => Task.CompletedTask;

    public override Task GetBufferFilteringCompleteFuture() => Task.CompletedTask;

    public override void FinishReadRecoveredState()
    {
    }

    public override void SetChannelStateWriter(IChannelStateWriter channelStateWriter)
    {
    }

    public override InputChannel GetChannel(int channelIndex) => throw new NotSupportedException();

    public override IReadOnlyList<InputChannelInfo> GetChannelInfos() =>
        [.. Enumerable.Range(0, numberOfInputChannels)
            .Select(index => new InputChannelInfo(gateIndex, index))];

    public override IReadOnlyList<InputChannelInfo> GetUnfinishedChannels() => [];

    public override EndOfDataStatus HasReceivedEndOfData() => EndOfDataStatus.NotEndOfData;

    public override BufferOrEvent? GetNext() => throw new NotSupportedException();

    public override BufferOrEvent? PollNext() => GetNext();

    public override void SendTaskEvent(TaskEvent @event)
    {
    }

    public override void ResumeGateConsumption()
    {
    }

    public override void ResumeConsumption(InputChannelInfo channelInfo)
    {
    }

    public override void AcknowledgeAllRecordsProcessed(InputChannelInfo channelInfo) =>
        throw new NotSupportedException();

    public override void TriggerDebloating()
    {
    }

    public override void Dispose() => GC.SuppressFinalize(this);
}
