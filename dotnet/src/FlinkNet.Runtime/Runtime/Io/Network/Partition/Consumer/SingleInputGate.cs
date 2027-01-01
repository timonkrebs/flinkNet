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
using FlinkNet.Core.Memory;
using FlinkNet.Runtime.Checkpoint.Channel;
using FlinkNet.Runtime.Concurrent;
using FlinkNet.Runtime.Event;
using FlinkNet.Runtime.Execution;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Io.Network.Api.Serialization;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.Throughput;
using FlinkNet.Util.Concurrent;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Runtime.Io.Network.Partition.Consumer;

/// <summary>
/// An input gate consumes one or more partitions of a single produced intermediate result. See
/// <see cref="InputGate"/> for an example.
///
/// <para>PORT NOTE: the gate only has channels within one process, whose partitions are known when the gate
/// is created. Channels to other machines and channels that are still unknown follow with the deployment of
/// tasks, and tiered storage and compressed buffers with batch jobs.</para>
/// </summary>
public class SingleInputGate : IndexedInputGate
{
    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(SingleInputGate));

    /// <summary>Lock object to guard partition requests and runtime channel updates.</summary>
    private readonly object _requestLock = new();

    /// <summary>The input channels, by their index.</summary>
    private readonly InputChannel?[] _channels;

    /// <summary>Channels, which notified this input gate about available data. It is also the lock of the
    /// fields below.</summary>
    private readonly PrioritizedDeque<InputChannel> _inputChannelsWithData = new();

    /// <summary>Field guaranteeing uniqueness for the queue of channels with data.</summary>
    private readonly bool[] _enqueuedInputChannelsWithData;

    private readonly bool[] _channelsWithEndOfPartitionEvents;

    private readonly bool[] _channelsWithEndOfUserRecords;

    private readonly int[] _lastPrioritySequenceNumber;

    /// <summary>The number of <see cref="EndOfData"/>s received from each input channel.</summary>
    private readonly int[] _endOfDatas;

    /// <summary>The number of <see cref="EndOfPartitionEvent"/>s received from each input channel.</summary>
    private readonly int[] _endOfPartitions;

    private readonly Func<IBufferPool> _bufferPoolFactory;

    private readonly TaskCompletionSource _closeFuture = new();

    private readonly ThroughputCalculator _throughputCalculator;

    private readonly BufferDebloater? _bufferDebloater;

    /// <summary>Buffer pool for incoming buffers. Incoming data from remote channels is copied to buffers
    /// from this pool.</summary>
    private IBufferPool? _bufferPool;

    private int _numChannelsWithEndOfPartitionEvents;

    private int _numChannelsWithEndOfUserRecords;

    private bool _hasReceivedAllEndOfPartitionEvents;

    private bool _hasReceivedEndOfData;

    private bool _shouldDrainOnEndOfData = true;

    /// <summary>Flag indicating whether partitions have been requested.</summary>
    private bool _requestedPartitionsFlag;

    private volatile bool _isClosed;

    private volatile bool _isCheckpointingDuringRecoveryEnabled;

    public SingleInputGate(
        string owningTaskName,
        int gateIndex,
        IntermediateDataSetID consumedResultId,
        ResultPartitionType consumedPartitionType,
        int numberOfInputChannels,
        Func<IBufferPool> bufferPoolFactory,
        IMemorySegmentProvider memorySegmentProvider,
        ThroughputCalculator throughputCalculator,
        BufferDebloater? bufferDebloater)
    {
        ArgumentNullException.ThrowIfNull(owningTaskName);
        ArgumentOutOfRangeException.ThrowIfNegative(gateIndex);
        ArgumentNullException.ThrowIfNull(consumedResultId);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(numberOfInputChannels);
        ArgumentNullException.ThrowIfNull(bufferPoolFactory);
        ArgumentNullException.ThrowIfNull(memorySegmentProvider);
        ArgumentNullException.ThrowIfNull(throughputCalculator);

        OwningTaskName = owningTaskName;
        GateIndex = gateIndex;
        ConsumedResultId = consumedResultId;
        ConsumedPartitionType = consumedPartitionType;
        NumberOfInputChannels = numberOfInputChannels;
        MemorySegmentProvider = memorySegmentProvider;
        _bufferPoolFactory = bufferPoolFactory;
        _throughputCalculator = throughputCalculator;
        _bufferDebloater = bufferDebloater;

        _channels = new InputChannel[numberOfInputChannels];
        _enqueuedInputChannelsWithData = new bool[numberOfInputChannels];
        _channelsWithEndOfPartitionEvents = new bool[numberOfInputChannels];
        _channelsWithEndOfUserRecords = new bool[numberOfInputChannels];
        _endOfDatas = new int[numberOfInputChannels];
        _endOfPartitions = new int[numberOfInputChannels];
        _lastPrioritySequenceNumber = new int[numberOfInputChannels];
        Array.Fill(_lastPrioritySequenceNumber, int.MinValue);
    }

    // ------------------------------------------------------------------------
    // Properties
    // ------------------------------------------------------------------------

    /// <summary>The name of the owning task, for logging purposes.</summary>
    public string OwningTaskName { get; }

    public override int GateIndex { get; }

    /// <summary>The ID of the consumed intermediate result. Each input gate consumes partitions of the
    /// intermediate result specified by this ID. This ID also identifies the input gate at the consuming
    /// task.</summary>
    public IntermediateDataSetID ConsumedResultId { get; }

    /// <summary>The type of the partition the input gate is consuming.</summary>
    public override ResultPartitionType ConsumedPartitionType { get; }

    /// <summary>The number of input channels (equivalent to the number of consumed partitions).</summary>
    public override int NumberOfInputChannels { get; }

    public IBufferPool BufferPool =>
        _bufferPool ?? throw new InvalidOperationException("The input gate has not been set up yet.");

    /// <summary>The pool of the gate, or null if the gate isn't set up yet.</summary>
    internal IBufferPool? BufferPoolOrNull => _bufferPool;

    internal IMemorySegmentProvider MemorySegmentProvider { get; }

    /// <summary>Completes when the gate is closed.</summary>
    public Task CloseFuture => _closeFuture.Task;

    public override bool IsCheckpointingDuringRecoveryEnabled
    {
        get => _isCheckpointingDuringRecoveryEnabled;
        set => _isCheckpointingDuringRecoveryEnabled = value;
    }

    public TimeSpan LastEstimatedTimeToConsume => BufferDebloater.LastEstimatedTimeToConsumeBuffers;

    private BufferDebloater BufferDebloater =>
        _bufferDebloater ?? throw new InvalidOperationException("Buffer debloater should not be null");

    /// <summary>Cancels the requests for local partitions that will be retriggered. Only initialized if
    /// actually needed.</summary>
    [VisibleForTesting]
    internal CancellationTokenSource? RetriggeredLocalRequests { get; private set; }

    [VisibleForTesting]
    internal IReadOnlyCollection<InputChannel> InputChannelsWithData => _inputChannelsWithData;

    /// <summary>The channels that have been set, by their index.</summary>
    [VisibleForTesting]
    internal IEnumerable<InputChannel> InputChannels => _channels.OfType<InputChannel>();

    public override InputChannel GetChannel(int channelIndex) =>
        _channels[channelIndex] ?? throw new InvalidOperationException(
            "The input channels have not been set yet.");

    public override IReadOnlyList<InputChannelInfo> GetUnfinishedChannels()
    {
        using (Synchronized.On(_inputChannelsWithData))
        {
            return [.. InputChannels
                .Where(channel => !_channelsWithEndOfPartitionEvents[channel.ChannelIndex])
                .Select(channel => channel.ChannelInfo)];
        }
    }

    [VisibleForTesting]
    internal int GetBuffersInUseCount() => InputChannels.Sum(channel => channel.GetBuffersInUseCount());

    [VisibleForTesting]
    public void AnnounceBufferSize(int newBufferSize)
    {
        foreach (InputChannel channel in InputChannels)
        {
            if (!channel.IsReleased)
            {
                channel.AnnounceBufferSize(newBufferSize);
            }
        }
    }

    public override void TriggerDebloating()
    {
        if (IsFinished || _isClosed)
        {
            return;
        }

        long currentThroughput = _throughputCalculator.CalculateThroughput();
        if (BufferDebloater.RecalculateBufferSize(
            currentThroughput, GetBuffersInUseCount()) is { } newBufferSize)
        {
            AnnounceBufferSize(newBufferSize);
        }
    }

    public int GetNumberOfQueuedBuffers() =>
        GetFromChannels("number", channel => channel.UnsynchronizedGetNumberOfQueuedBuffers());

    public long GetSizeOfQueuedBuffers() =>
        GetFromChannels("size", channel => channel.UnsynchronizedGetSizeOfQueuedBuffers());

    private T GetFromChannels<T>(string name, Func<InputChannel, T> get)
        where T : struct, System.Numerics.INumber<T>
    {
        // re-try 3 times, if fails, return 0 for "unknown"
        for (int retry = 0; retry < 3; retry++)
        {
            try
            {
                return InputChannels.Aggregate(T.Zero, (total, channel) => total + get(channel));
            }
            catch (Exception e)
            {
                Log.LogDebug(e, "Fail to get {Name} of queued buffers.", name);
            }
        }

        return T.Zero;
    }

    // ------------------------------------------------------------------------
    // Setup/Life-cycle
    // ------------------------------------------------------------------------

    public override void Setup()
    {
        if (_bufferPool is not null)
        {
            throw new InvalidOperationException(
                "Bug in input gate setup logic: Already registered buffer pool.");
        }

        SetBufferPool(_bufferPoolFactory());
        SetupChannels();
    }

    public void SetBufferPool(IBufferPool bufferPool)
    {
        ArgumentNullException.ThrowIfNull(bufferPool);
        if (_bufferPool is not null)
        {
            throw new InvalidOperationException(
                "Bug in input gate setup logic: buffer pool has already been set for this input gate.");
        }
        _bufferPool = bufferPool;
    }

    /// <summary>Assign the exclusive buffers to all remote input channels directly for credit-based
    /// mode.</summary>
    [VisibleForTesting]
    public void SetupChannels()
    {
        // Allocate enough exclusive and floating buffers to guarantee that job can make progress.
        // Note: An exception will be thrown if there is no buffer available in the given timeout.

        // First allocate a single floating buffer to avoid potential deadlock when the exclusive
        // buffer is 0. See FLINK-24035 for more information.
        BufferPool.ReserveSegments(1);

        // Next allocate the exclusive buffers per channel when the number of exclusive buffer is
        // larger than 0.
        using (Synchronized.On(_requestLock))
        {
            foreach (InputChannel inputChannel in InputChannels)
            {
                inputChannel.Setup();
            }
        }
    }

    public void SetInputChannels(params InputChannel[] channels)
    {
        if (channels.Length != NumberOfInputChannels)
        {
            throw new ArgumentException(
                $"Expected {NumberOfInputChannels} channels, but got {channels.Length}");
        }

        using (Synchronized.On(_requestLock))
        {
            channels.CopyTo(_channels, 0);
        }
    }

    public override Task GetStateConsumedFuture() =>
        WhenAllRecovered(channel => channel.StateConsumedFuture);

    public override Task GetBufferFilteringCompleteFuture() =>
        WhenAllRecovered(channel => channel.BufferFilteringCompleteFuture);

    private Task WhenAllRecovered(Func<RecoveredInputChannel, Task> getFuture)
    {
        using (Synchronized.On(_requestLock))
        {
            return Task.WhenAll(_channels.OfType<RecoveredInputChannel>().Select(getFuture));
        }
    }

    public override void FinishReadRecoveredState()
    {
        foreach (RecoveredInputChannel channel in _channels.OfType<RecoveredInputChannel>())
        {
            channel.FinishReadRecoveredState();
        }
    }

    public override void RequestPartitions()
    {
        using (Synchronized.On(_requestLock))
        {
            if (_requestedPartitionsFlag)
            {
                return;
            }
            if (_isClosed)
            {
                throw new InvalidOperationException("Already released.");
            }

            // Sanity checks
            int numInputChannels = InputChannels.Select(channel => channel.ChannelInfo).Distinct().Count();
            if (NumberOfInputChannels != numInputChannels)
            {
                // PORT NOTE: Java mixes up the two numbers in its message.
                throw new InvalidOperationException(
                    $"Bug in input gate setup logic: mismatch between number of total input channels "
                        + $"[{NumberOfInputChannels}] and the currently set number of input channels "
                        + $"[{numInputChannels}].");
            }

            ConvertRecoveredInputChannels();
            InternalRequestPartitions();
            _requestedPartitionsFlag = true;
        }
    }

    /// <summary>Converts all <see cref="RecoveredInputChannel"/>s to their real channel types.</summary>
    [VisibleForTesting]
    public void ConvertRecoveredInputChannels()
    {
        Log.LogDebug(
            "Converting recovered input channels ({NumberOfChannels} channels)", NumberOfInputChannels);
        foreach (RecoveredInputChannel recoveredChannel in
            _channels.OfType<RecoveredInputChannel>().ToArray())
        {
            try
            {
                // Phase 1: Convert channel and release resources outside the lock.
                // These calls may acquire the lock on the received buffers internally, so they
                // run outside the lock of this gate to maintain a consistent lock
                // order with OnRecoveredStateBuffer() which acquires the one on the received buffers
                // first and then the one of this gate.
                InputChannel realInputChannel = recoveredChannel.ToInputChannel();
                recoveredChannel.ReleaseAllResources();
                int buffersInUseCount = realInputChannel.GetBuffersInUseCount();

                // Phase 2: Atomically update data structures under the lock.
                int index = recoveredChannel.ChannelIndex;
                using (Synchronized.On(_inputChannelsWithData))
                {
                    RemoveFromQueue(recoveredChannel);
                    _channels[index] = realInputChannel;
                    if (buffersInUseCount > 0)
                    {
                        _inputChannelsWithData.Add(realInputChannel);
                        _enqueuedInputChannelsWithData[index] = true;
                    }
                }
            }
            catch (Exception e)
            {
                recoveredChannel.SetError(e);
                return;
            }
        }
    }

    private void InternalRequestPartitions()
    {
        foreach (InputChannel inputChannel in InputChannels)
        {
            try
            {
                inputChannel.RequestSubpartitions();
            }
            catch (Exception e)
            {
                inputChannel.SetError(e);
                return;
            }
        }
    }

    /// <summary>Retriggers a partition request.</summary>
    public void RetriggerPartitionRequest(InputChannelInfo inputChannelInfo)
    {
        using (Synchronized.On(_requestLock))
        {
            if (_isClosed)
            {
                return;
            }

            InputChannel channel = GetChannel(inputChannelInfo.InputChannelIdx);
            Log.LogDebug(
                "{TaskName}: Retriggering partition request {PartitionId}:{IndexSet}.",
                OwningTaskName,
                channel.PartitionId,
                channel.ConsumedSubpartitionIndexSet);

            if (channel is not LocalInputChannel localChannel)
            {
                throw new InvalidOperationException(
                    $"Unexpected type of channel to retrigger partition: {channel.GetType()}");
            }
            RetriggeredLocalRequests ??= new CancellationTokenSource();
            localChannel.RetriggerSubpartitionRequest(ScheduleLocalRequest);
        }
    }

    private void ScheduleLocalRequest(Action request, TimeSpan delay) =>
        _ = Task.Delay(delay, RetriggeredLocalRequests!.Token).ContinueWith(
            _ => request(),
            CancellationToken.None,
            TaskContinuationOptions.OnlyOnRanToCompletion,
            TaskScheduler.Default);

    public override void Dispose()
    {
        GC.SuppressFinalize(this);
        try
        {
            using (Synchronized.On(_requestLock))
            {
                if (_isClosed)
                {
                    return;
                }

                Log.LogDebug("{TaskName}: Releasing {Gate}.", OwningTaskName, this);

                RetriggeredLocalRequests?.Cancel();

                foreach (InputChannel inputChannel in InputChannels)
                {
                    try
                    {
                        inputChannel.ReleaseAllResources();
                    }
                    catch (Exception e)
                    {
                        // PORT NOTE: Java only catches IOExceptions here. With any other error, it neither
                        // releases the remaining channels nor the buffer pool.
                        Log.LogWarning(
                            e,
                            "{TaskName}: Error during release of channel resources: {Message}.",
                            OwningTaskName,
                            e.Message);
                    }
                }

                _isClosed = true;

                // The buffer pool can actually be destroyed immediately after the
                // reader received all of the data from the input channels.
                _bufferPool?.LazyDestroy();
            }
        }
        finally
        {
            FutureUtils.Complete(_closeFuture);
            using (Synchronized.On(_inputChannelsWithData))
            {
                Monitor.PulseAll(_inputChannelsWithData);
            }
        }
    }

    public override bool IsFinished => _hasReceivedAllEndOfPartitionEvents;

    public override EndOfDataStatus HasReceivedEndOfData()
    {
        if (!_hasReceivedEndOfData)
        {
            return EndOfDataStatus.NotEndOfData;
        }
        return _shouldDrainOnEndOfData ? EndOfDataStatus.Drained : EndOfDataStatus.Stopped;
    }

    public override string ToString() =>
        FormattableString.Invariant(
            $"SingleInputGate{{owningTaskName='{OwningTaskName}', gateIndex={GateIndex}}}");

    // ------------------------------------------------------------------------
    // Consume
    // ------------------------------------------------------------------------

    public override BufferOrEvent? GetNext() => GetNextBufferOrEvent(blocking: true);

    public override BufferOrEvent? PollNext() => GetNextBufferOrEvent(blocking: false);

    private BufferOrEvent? GetNextBufferOrEvent(bool blocking)
    {
        if (_hasReceivedAllEndOfPartitionEvents)
        {
            return null;
        }

        if (_isClosed)
        {
            throw new CancelTaskException("Input gate is already closed.");
        }

        if (WaitAndGetNextData(blocking) is not { } next)
        {
            _throughputCalculator.PauseMeasurement();
            return null;
        }

        _throughputCalculator.ResumeMeasurement();

        BufferOrEvent bufferOrEvent = next.Data.IsBuffer
            ? new BufferOrEvent(
                next.Data, next.Input.ChannelInfo, next.MoreAvailable, next.MorePriorityEvents)
            : TransformEvent(next.Data, next.MoreAvailable, next.Input, next.MorePriorityEvents);
        _throughputCalculator.IncomingDataSize(bufferOrEvent.Size);
        return bufferOrEvent;
    }

    private InputWithData<InputChannel, IBuffer>? WaitAndGetNextData(bool blocking)
    {
        while (true)
        {
            using (Synchronized.On(_inputChannelsWithData))
            {
                if (GetChannel(blocking) is not { } inputChannel)
                {
                    return null;
                }

                if (ReadRecoveredOrNormalBuffer(inputChannel) is not { } buffer)
                {
                    CheckUnavailability();
                    continue;
                }

                if (IsEndOfOneSubpartition(inputChannel, buffer))
                {
                    buffer.RecycleBuffer();
                    continue;
                }

                bool morePriorityEvents = _inputChannelsWithData.NumPriorityElements > 0;
                if (buffer.DataType.HasPriority() && !morePriorityEvents)
                {
                    PriorityAvailabilityHelper.ResetUnavailable();
                }
                CheckUnavailability();
                return new InputWithData<InputChannel, IBuffer>(
                    inputChannel, buffer, !_inputChannelsWithData.IsEmpty, morePriorityEvents);
            }
        }
    }

    /// <summary>Tells if the event only is the end of one of several subpartitions that the channel
    /// consumes.</summary>
    private bool IsEndOfOneSubpartition(InputChannel inputChannel, IBuffer buffer)
    {
        int numSubpartitions = inputChannel.ConsumedSubpartitionIndexSet.Size;
        if (numSubpartitions <= 1)
        {
            return false;
        }

        return buffer.DataType switch
        {
            BufferDataType.EndOfData => ++_endOfDatas[inputChannel.ChannelIndex] < numSubpartitions,
            BufferDataType.EndOfPartition => ++_endOfPartitions[inputChannel.ChannelIndex] < numSubpartitions,
            _ => false,
        };
    }

    private IBuffer? ReadRecoveredOrNormalBuffer(InputChannel inputChannel)
    {
        // Firstly, read the buffers from the recovered channel
        if (inputChannel is RecoveredInputChannel { IsReleased: false } recoveredChannel)
        {
            IBuffer? buffer = ReadBufferFromInputChannel(inputChannel);
            if (!recoveredChannel.StateConsumedFuture.IsCompleted)
            {
                return buffer;
            }
        }

        //  After the recovered buffers are read, read the normal buffers
        return ReadBufferFromInputChannel(inputChannel);
    }

    private IBuffer? ReadBufferFromInputChannel(InputChannel inputChannel)
    {
        if (inputChannel.GetNextBuffer() is not { } bufferAndAvailability)
        {
            return null;
        }

        if (bufferAndAvailability.MoreAvailable)
        {
            // enqueue the inputChannel at the end to avoid starvation
            QueueChannelUnsafe(inputChannel, bufferAndAvailability.MorePriorityEvents);
        }

        if (bufferAndAvailability.HasPriority)
        {
            _lastPrioritySequenceNumber[inputChannel.ChannelIndex] = bufferAndAvailability.SequenceNumber;
        }

        return bufferAndAvailability.Buffer;
    }

    /// <summary>The caller holds the lock.</summary>
    private void CheckUnavailability()
    {
        if (_inputChannelsWithData.IsEmpty)
        {
            AvailabilityHelper.ResetUnavailable();
        }
    }

    private BufferOrEvent TransformEvent(
        IBuffer buffer, bool moreAvailable, InputChannel currentChannel, bool morePriorityEvents)
    {
        bool hasPriority = buffer.DataType.HasPriority();
        int size = buffer.Size;
        AbstractEvent @event;
        try
        {
            @event = EventSerializer.FromBuffer(buffer);
        }
        finally
        {
            buffer.RecycleBuffer();
        }

        int channelIndex = currentChannel.ChannelIndex;
        switch (@event)
        {
            case EndOfPartitionEvent:
                using (Synchronized.On(_inputChannelsWithData))
                {
                    MarkOnce(_channelsWithEndOfPartitionEvents, channelIndex);
                    _hasReceivedAllEndOfPartitionEvents =
                        ++_numChannelsWithEndOfPartitionEvents == NumberOfInputChannels;
                    RemoveFromQueue(currentChannel);
                }

                if (_hasReceivedAllEndOfPartitionEvents)
                {
                    // Because of race condition between:
                    // 1. releasing the lock in this method and reaching this place
                    // 2. empty data notification that re-enqueues a channel we can end up with
                    // moreAvailable flag set to true, while we expect no more data.
                    moreAvailable = false;
                    MarkAvailable();
                }

                currentChannel.ReleaseAllResources();
                break;

            case EndOfData endOfData:
                using (Synchronized.On(_inputChannelsWithData))
                {
                    MarkOnce(_channelsWithEndOfUserRecords, channelIndex);
                    _hasReceivedEndOfData = ++_numChannelsWithEndOfUserRecords == NumberOfInputChannels;
                    _shouldDrainOnEndOfData &= endOfData.StopMode == StopMode.Drain;
                }
                break;
        }

        return new BufferOrEvent(
            @event, hasPriority, currentChannel.ChannelInfo, moreAvailable, size, morePriorityEvents);
    }

    private static void MarkOnce(bool[] marks, int channelIndex)
    {
        if (marks[channelIndex])
        {
            throw new InvalidOperationException($"Channel {channelIndex} has already ended.");
        }
        marks[channelIndex] = true;
    }

    private void RemoveFromQueue(InputChannel channel)
    {
        _enqueuedInputChannelsWithData[channel.ChannelIndex] = false;
        if (_inputChannelsWithData.Contains(channel))
        {
            _inputChannelsWithData.GetAndRemove(other => other == channel);
        }
    }

    private void MarkAvailable()
    {
        TaskCompletionSource? toNotify;
        using (Synchronized.On(_inputChannelsWithData))
        {
            toNotify = AvailabilityHelper.GetUnavailableToResetAvailable();
        }
        FutureUtils.Complete(toNotify);
    }

    public override void SendTaskEvent(TaskEvent @event)
    {
        using (Synchronized.On(_requestLock))
        {
            foreach (InputChannel inputChannel in InputChannels)
            {
                inputChannel.SendTaskEvent(@event);
            }
        }
    }

    public override void ResumeGateConsumption()
    {
        CheckNotFinished();
        foreach (InputChannel inputChannel in InputChannels)
        {
            inputChannel.ResumeConsumption();
        }
    }

    public override void ResumeConsumption(InputChannelInfo channelInfo)
    {
        CheckNotFinished();
        GetChannel(channelInfo.InputChannelIdx).ResumeConsumption();
    }

    public override void AcknowledgeAllRecordsProcessed(InputChannelInfo channelInfo)
    {
        CheckNotFinished();
        GetChannel(channelInfo.InputChannelIdx).AcknowledgeAllRecordsProcessed();
    }

    private void CheckNotFinished()
    {
        if (IsFinished)
        {
            throw new InvalidOperationException("InputGate already finished.");
        }
    }

    // ------------------------------------------------------------------------
    // Channel notifications
    // ------------------------------------------------------------------------

    internal void NotifyChannelNonEmpty(InputChannel channel) =>
        QueueChannel(channel, prioritySequenceNumber: null);

    /// <summary>
    /// Notifies that the respective channel has a priority event at the head for the given buffer number.
    ///
    /// <para>The buffer number limits the notification to the respective buffer and voids the whole
    /// notification in case that the buffer has been polled in the meantime. That is, if task thread polls
    /// the enqueued priority buffer before this notification occurs (notification is not performed under
    /// lock), this buffer number allows <see cref="QueueChannel"/> to avoid spurious priority
    /// wake-ups.</para>
    /// </summary>
    internal void NotifyPriorityEvent(InputChannel inputChannel, int prioritySequenceNumber) =>
        QueueChannel(inputChannel, prioritySequenceNumber);

    private void QueueChannel(InputChannel channel, int? prioritySequenceNumber)
    {
        using var notification = new GateNotificationHelper(this, _inputChannelsWithData);
        using (Synchronized.On(_inputChannelsWithData))
        {
            if (prioritySequenceNumber is { } sequenceNumber
                && IsOutdated(sequenceNumber, _lastPrioritySequenceNumber[channel.ChannelIndex]))
            {
                // priority event at the given offset already polled (notification is not atomic in respect to
                // buffer enqueuing), so just ignore the notification
                return;
            }

            bool priority = prioritySequenceNumber is not null;
            if (!QueueChannelUnsafe(channel, priority))
            {
                return;
            }

            if (priority && _inputChannelsWithData.NumPriorityElements == 1)
            {
                notification.NotifyPriority();
            }
            if (_inputChannelsWithData.Count == 1)
            {
                notification.NotifyDataAvailable();
            }
        }
    }

    private static bool IsOutdated(int sequenceNumber, int lastSequenceNumber)
    {
        if (lastSequenceNumber < 0 != sequenceNumber < 0
            && Math.Max(lastSequenceNumber, sequenceNumber) > int.MaxValue / 2)
        {
            // probably overflow of one of the two numbers, the negative one is greater then
            return lastSequenceNumber < 0;
        }
        return lastSequenceNumber >= sequenceNumber;
    }

    /// <summary>Queues the channel if not already enqueued and not received
    /// <see cref="EndOfPartitionEvent"/>, potentially raising the priority. The caller holds the
    /// lock.</summary>
    /// <returns>true iff it has been enqueued/prioritized</returns>
    private bool QueueChannelUnsafe(InputChannel channel, bool priority)
    {
        if (_channelsWithEndOfPartitionEvents[channel.ChannelIndex])
        {
            return false;
        }

        bool alreadyEnqueued = _enqueuedInputChannelsWithData[channel.ChannelIndex];
        if (alreadyEnqueued && (!priority || _inputChannelsWithData.ContainsPriorityElement(channel)))
        {
            // already notified / prioritized (double notification), ignore
            return false;
        }

        _inputChannelsWithData.Add(channel, priority, alreadyEnqueued);
        _enqueuedInputChannelsWithData[channel.ChannelIndex] = true;
        return true;
    }

    /// <summary>Returns the next channel with data. The caller holds the lock.</summary>
    private InputChannel? GetChannel(bool blocking)
    {
        while (true)
        {
            if (_inputChannelsWithData.Poll() is { } inputChannel)
            {
                _enqueuedInputChannelsWithData[inputChannel.ChannelIndex] = false;
                return inputChannel;
            }

            if (_isClosed)
            {
                throw new InvalidOperationException("Released");
            }

            if (!blocking)
            {
                AvailabilityHelper.ResetUnavailable();
                return null;
            }
            Monitor.Wait(_inputChannelsWithData);
        }
    }
}
