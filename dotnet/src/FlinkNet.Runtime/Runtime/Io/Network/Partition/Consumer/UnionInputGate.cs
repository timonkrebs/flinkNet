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
using FlinkNet.Runtime.Concurrent;
using FlinkNet.Runtime.Event;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Util.Concurrent;

namespace FlinkNet.Runtime.Io.Network.Partition.Consumer;

/// <summary>
/// Input gate wrapper to union the input from multiple input gates.
///
/// <para>Each input gate has input channels attached from which it reads data. At each input gate, the input
/// channels have unique IDs from 0 (inclusive) to the number of input channels (exclusive).</para>
///
/// <code>
/// +---+---+      +---+---+---+
/// | 0 | 1 |      | 0 | 1 | 2 |
/// +--------------+--------------+
/// | Input gate 0 | Input gate 1 |
/// +--------------+--------------+
/// </code>
///
/// <para>The union input gate maps these IDs from 0 to the *total* number of input channels across all
/// unioned input gates, e.g. the channels of input gate 0 keep their original indexes and the channel indexes
/// of input gate 1 are set off by 2 to 2--4.</para>
///
/// <code>
/// +---+---++---+---+---+
/// | 0 | 1 || 2 | 3 | 4 |
/// +--------------------+
/// | Union input gate   |
/// +--------------------+
/// </code>
///
/// <para><b>It is NOT possible to recursively union union input gates.</b></para>
/// </summary>
public class UnionInputGate : InputGate
{
    /// <summary>The input gates to union.</summary>
    private readonly SortedDictionary<int, IndexedInputGate> _inputGatesByGateIndex = [];

    private readonly HashSet<IndexedInputGate> _inputGatesWithRemainingData;

    private readonly HashSet<IndexedInputGate> _inputGatesWithRemainingUserData;

    /// <summary>Gates, which notified this input gate about available data. We are using it as a FIFO queue
    /// of <see cref="InputGate"/>s to avoid starvation and provide some basic fairness. It is also a
    /// lock.</summary>
    private readonly PrioritizedDeque<IndexedInputGate> _inputGatesWithData = new();

    private readonly int[] _inputChannelToInputGateIndex;

    /// <summary>A mapping from input gate index to (logical) channel index offset. Valid channel indexes go
    /// from 0 (inclusive) to the total number of input channels (exclusive).</summary>
    private readonly int[] _inputGateChannelIndexOffsets;

    private bool _shouldDrainOnEndOfData = true;

    public UnionInputGate(params IndexedInputGate[] inputGates)
    {
        if (inputGates.Length <= 1)
        {
            throw new ArgumentException("Union input gate should union at least two input gates.");
        }

        foreach (IndexedInputGate inputGate in inputGates)
        {
            if (!_inputGatesByGateIndex.TryAdd(inputGate.GateIndex, inputGate))
            {
                throw new ArgumentException(
                    "Union of two input gates with the same gate index. Given indices: "
                        + $"[{string.Join(", ", inputGates.Select(gate => gate.GateIndex))}]");
            }
        }
        _inputGatesWithRemainingData = [.. inputGates];
        _inputGatesWithRemainingUserData = [.. inputGates];

        _inputGateChannelIndexOffsets = new int[inputGates.Max(gate => gate.GateIndex) + 1];
        _inputChannelToInputGateIndex = new int[inputGates.Sum(gate => gate.NumberOfInputChannels)];
        int currentNumberOfInputChannels = 0;
        foreach (IndexedInputGate inputGate in inputGates)
        {
            _inputGateChannelIndexOffsets[inputGate.GateIndex] = currentNumberOfInputChannels;
            Array.Fill(
                _inputChannelToInputGateIndex,
                inputGate.GateIndex,
                currentNumberOfInputChannels,
                inputGate.NumberOfInputChannels);
            currentNumberOfInputChannels += inputGate.NumberOfInputChannels;
        }

        using (Synchronized.On(_inputGatesWithData))
        {
            foreach (IndexedInputGate inputGate in inputGates)
            {
                Task available = inputGate.GetAvailableFuture();
                if (available.IsCompleted)
                {
                    _inputGatesWithData.Add(inputGate);
                }
                else
                {
                    QueueInputGateWhen(available, inputGate, priority: false);
                }

                QueueInputGateWhen(inputGate.GetPriorityEventAvailableFuture(), inputGate, priority: true);
            }

            if (!_inputGatesWithData.IsEmpty)
            {
                AvailabilityHelper.ResetAvailable();
            }
        }
    }

    /// <summary>The total number of input channels across all unioned input gates.</summary>
    public override int NumberOfInputChannels => _inputChannelToInputGateIndex.Length;

    public override InputChannel GetChannel(int channelIndex)
    {
        int gateIndex = _inputChannelToInputGateIndex[channelIndex];
        return _inputGatesByGateIndex[gateIndex].GetChannel(
            channelIndex - _inputGateChannelIndexOffsets[gateIndex]);
    }

    public override bool IsFinished => _inputGatesWithRemainingData.Count == 0;

    public override EndOfDataStatus HasReceivedEndOfData()
    {
        if (_inputGatesWithRemainingUserData.Count > 0)
        {
            return EndOfDataStatus.NotEndOfData;
        }
        return _shouldDrainOnEndOfData ? EndOfDataStatus.Drained : EndOfDataStatus.Stopped;
    }

    public override BufferOrEvent? GetNext() => GetNextBufferOrEvent(blocking: true);

    public override BufferOrEvent? PollNext() => GetNextBufferOrEvent(blocking: false);

    private BufferOrEvent? GetNextBufferOrEvent(bool blocking)
    {
        if (IsFinished || WaitAndGetNextData(blocking) is not { } next)
        {
            return null;
        }

        HandleEndOfPartitionEvent(next.Data, next.Input);
        HandleEndOfUserDataEvent(next.Data, next.Input);
        if (!next.Data.MoreAvailable)
        {
            next.Data.MoreAvailable = next.MoreAvailable;
        }
        return next.Data;
    }

    private InputWithData<IndexedInputGate, BufferOrEvent>? WaitAndGetNextData(bool blocking)
    {
        while (true)
        {
            using (Synchronized.On(_inputGatesWithData))
            {
                if (GetInputGate(blocking) is not { } inputGate)
                {
                    return null;
                }

                if (inputGate.PollNext() is not { } next)
                {
                    QueueInputGateWhen(inputGate.GetAvailableFuture(), inputGate, priority: false);
                    continue;
                }

                return ProcessBufferOrEvent(inputGate, next);
            }
        }
    }

    /// <summary>The caller holds the lock.</summary>
    private InputWithData<IndexedInputGate, BufferOrEvent> ProcessBufferOrEvent(
        IndexedInputGate inputGate, BufferOrEvent bufferOrEvent)
    {
        if (bufferOrEvent.MoreAvailable)
        {
            // enqueue the inputGate at the end to avoid starvation
            _inputGatesWithData.Add(inputGate, bufferOrEvent.MorePriorityEvents, prioritize: false);
        }
        else if (!inputGate.IsFinished)
        {
            QueueInputGateWhen(inputGate.GetAvailableFuture(), inputGate, priority: false);
        }

        if (bufferOrEvent.HasPriority && !bufferOrEvent.MorePriorityEvents)
        {
            QueueInputGateWhen(inputGate.GetPriorityEventAvailableFuture(), inputGate, priority: true);
        }

        bool morePriorityEvents = _inputGatesWithData.NumPriorityElements > 0;
        if (bufferOrEvent.HasPriority && !morePriorityEvents)
        {
            PriorityAvailabilityHelper.ResetUnavailable();
        }

        return new InputWithData<IndexedInputGate, BufferOrEvent>(
            inputGate, bufferOrEvent, !_inputGatesWithData.IsEmpty, morePriorityEvents);
    }

    private void HandleEndOfPartitionEvent(BufferOrEvent bufferOrEvent, IndexedInputGate inputGate)
    {
        if (bufferOrEvent.Event is EndOfPartitionEvent && inputGate.IsFinished)
        {
            if (bufferOrEvent.MoreAvailable)
            {
                throw new InvalidOperationException("The input gate has more data after its end.");
            }
            RemoveGate(_inputGatesWithRemainingData, inputGate);
            if (IsFinished)
            {
                MarkAvailable();
            }
        }
    }

    private void HandleEndOfUserDataEvent(BufferOrEvent bufferOrEvent, IndexedInputGate inputGate)
    {
        if (bufferOrEvent.Event is EndOfData
            && inputGate.HasReceivedEndOfData() is var status and not EndOfDataStatus.NotEndOfData)
        {
            _shouldDrainOnEndOfData &= status == EndOfDataStatus.Drained;
            RemoveGate(_inputGatesWithRemainingUserData, inputGate);
        }
    }

    private static void RemoveGate(HashSet<IndexedInputGate> remainingGates, IndexedInputGate inputGate)
    {
        if (!remainingGates.Remove(inputGate))
        {
            throw new InvalidOperationException("Couldn't find input gate in set of remaining input gates.");
        }
    }

    private void MarkAvailable()
    {
        TaskCompletionSource? toNotify;
        using (Synchronized.On(_inputGatesWithData))
        {
            toNotify = AvailabilityHelper.GetUnavailableToResetAvailable();
        }
        FutureUtils.Complete(toNotify);
    }

    public override void SendTaskEvent(TaskEvent @event)
    {
        foreach (InputGate inputGate in _inputGatesByGateIndex.Values)
        {
            inputGate.SendTaskEvent(@event);
        }
    }

    public override void ResumeGateConsumption()
    {
        foreach (InputGate inputGate in _inputGatesByGateIndex.Values)
        {
            inputGate.ResumeGateConsumption();
        }
    }

    public override void ResumeConsumption(InputChannelInfo channelInfo) =>
        _inputGatesByGateIndex[channelInfo.GateIdx].ResumeConsumption(channelInfo);

    public override void AcknowledgeAllRecordsProcessed(InputChannelInfo channelInfo) =>
        _inputGatesByGateIndex[channelInfo.GateIdx].AcknowledgeAllRecordsProcessed(channelInfo);

    public override void Setup()
    {
    }

    public override Task GetStateConsumedFuture() =>
        Task.WhenAll(_inputGatesByGateIndex.Values.Select(gate => gate.GetStateConsumedFuture()));

    public override Task GetBufferFilteringCompleteFuture() =>
        Task.WhenAll(_inputGatesByGateIndex.Values.Select(gate => gate.GetBufferFilteringCompleteFuture()));

    public override void RequestPartitions()
    {
        foreach (InputGate inputGate in _inputGatesByGateIndex.Values)
        {
            inputGate.RequestPartitions();
        }
    }

    public override void FinishReadRecoveredState()
    {
        foreach (InputGate inputGate in _inputGatesByGateIndex.Values)
        {
            inputGate.FinishReadRecoveredState();
        }
    }

    /// <summary>Does nothing. The owner of the unioned input gates closes them.</summary>
    public override void Dispose() => GC.SuppressFinalize(this);

    public override string ToString() =>
        $"UnionInputGate{{inputGates=[{string.Join(", ", _inputGatesByGateIndex.Values)}]}}";

    private void QueueInputGateWhen(Task future, IndexedInputGate inputGate, bool priority) =>
        FutureUtils.AssertNoException(FutureUtils.ThenRun(future, () => QueueInputGate(inputGate, priority)));

    private void QueueInputGate(IndexedInputGate inputGate, bool priority)
    {
        using var notification = new GateNotificationHelper(this, _inputGatesWithData);
        using (Synchronized.On(_inputGatesWithData))
        {
            bool alreadyEnqueued = _inputGatesWithData.Contains(inputGate);
            if (alreadyEnqueued && (!priority || _inputGatesWithData.ContainsPriorityElement(inputGate)))
            {
                // already notified / prioritized (double notification), ignore
                return;
            }

            if (priority && !inputGate.GetPriorityEventAvailableFuture().IsCompleted)
            {
                // Since notification is not atomic in respect to gate enqueuing, priority event may already
                // be polled by task thread when another thread enqueues the gate, so just ignore the
                // notification.
                return;
            }

            _inputGatesWithData.Add(inputGate, priority, alreadyEnqueued);
            if (priority && _inputGatesWithData.NumPriorityElements == 1)
            {
                notification.NotifyPriority();
            }
            if (_inputGatesWithData.Count == 1)
            {
                notification.NotifyDataAvailable();
            }
        }
    }

    /// <summary>Returns the next gate with data. The caller holds the lock.</summary>
    private IndexedInputGate? GetInputGate(bool blocking)
    {
        while (true)
        {
            if (_inputGatesWithData.Poll() is { } inputGate)
            {
                return inputGate;
            }

            if (!blocking)
            {
                AvailabilityHelper.ResetUnavailable();
                return null;
            }
            Monitor.Wait(_inputGatesWithData);
        }
    }
}
