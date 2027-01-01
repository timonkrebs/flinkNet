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

using FlinkNet.Metrics;
using FlinkNet.Runtime.Checkpoint.Channel;
using FlinkNet.Runtime.Event;
using FlinkNet.Runtime.Io;
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;

namespace FlinkNet.Runtime.TaskManager;

/// <summary>
/// This class wraps <see cref="InputGate"/> provided by shuffle service and it is mainly used for increasing
/// general input metrics from <c>TaskIOMetricGroup</c>.
/// </summary>
/// <param name="inputGate">The gate to wrap.</param>
/// <param name="numBytesIn">Counts the bytes that have been read.</param>
public class InputGateWithMetrics(IndexedInputGate inputGate, ICounter numBytesIn) : IndexedInputGate
{
    public override int NumberOfInputChannels => inputGate.NumberOfInputChannels;

    public override int GateIndex => inputGate.GateIndex;

    public override ResultPartitionType ConsumedPartitionType => inputGate.ConsumedPartitionType;

    public override bool IsFinished => inputGate.IsFinished;

    public override bool IsCheckpointingDuringRecoveryEnabled
    {
        get => inputGate.IsCheckpointingDuringRecoveryEnabled;
        set => inputGate.IsCheckpointingDuringRecoveryEnabled = value;
    }

    public override InputChannel GetChannel(int channelIndex) => inputGate.GetChannel(channelIndex);

    public override IReadOnlyList<InputChannelInfo> GetUnfinishedChannels() =>
        inputGate.GetUnfinishedChannels();

    public override EndOfDataStatus HasReceivedEndOfData() => inputGate.HasReceivedEndOfData();

    public override Task GetAvailableFuture() => inputGate.GetAvailableFuture();

    public override Task GetPriorityEventAvailableFuture() => inputGate.GetPriorityEventAvailableFuture();

    public override Task GetStateConsumedFuture() => inputGate.GetStateConsumedFuture();

    public override Task GetBufferFilteringCompleteFuture() => inputGate.GetBufferFilteringCompleteFuture();

    public override void Setup() => inputGate.Setup();

    public override void RequestPartitions() => inputGate.RequestPartitions();

    public override void SetChannelStateWriter(IChannelStateWriter channelStateWriter) =>
        inputGate.SetChannelStateWriter(channelStateWriter);

    public override void FinishReadRecoveredState() => inputGate.FinishReadRecoveredState();

    public override BufferOrEvent? GetNext() => UpdateMetrics(inputGate.GetNext());

    public override BufferOrEvent? PollNext() => UpdateMetrics(inputGate.PollNext());

    public override void SendTaskEvent(TaskEvent @event) => inputGate.SendTaskEvent(@event);

    public override void ResumeGateConsumption() => inputGate.ResumeGateConsumption();

    public override void ResumeConsumption(InputChannelInfo channelInfo) =>
        inputGate.ResumeConsumption(channelInfo);

    public override void AcknowledgeAllRecordsProcessed(InputChannelInfo channelInfo) =>
        inputGate.AcknowledgeAllRecordsProcessed(channelInfo);

    public override void TriggerDebloating() => inputGate.TriggerDebloating();

    public override void Dispose() => inputGate.Dispose();

    private BufferOrEvent? UpdateMetrics(BufferOrEvent? bufferOrEvent)
    {
        if (bufferOrEvent is not null)
        {
            numBytesIn.Inc(bufferOrEvent.Size);
        }
        return bufferOrEvent;
    }
}
