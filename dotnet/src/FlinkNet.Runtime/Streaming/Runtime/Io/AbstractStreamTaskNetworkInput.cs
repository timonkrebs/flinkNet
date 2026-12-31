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

using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Runtime.Checkpoint.Channel;
using FlinkNet.Runtime.Event;
using FlinkNet.Runtime.Io;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Io.Network.Api.Serialization;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Runtime.Plugable;
using FlinkNet.Streaming.Api.Watermarks;
using FlinkNet.Streaming.Runtime.Io.Checkpointing;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Streaming.Runtime.WatermarkStatuses;
using FlinkNet.Util;

namespace FlinkNet.Streaming.Runtime.Io;

/// <summary>
/// Base class for network-based <see cref="IStreamTaskInput{T}"/> where each channel has a designated
/// <see cref="IRecordDeserializer{T}"/> for spanning records. Specific implementation bind it to a specific
/// <see cref="IRecordDeserializer{T}"/>.
///
/// <para>PORT NOTE: the watermarks that a program of the DataStream API v2 declares itself follow with that
/// API. Java also ignores it if a deserializer can't be released after its channel had a transport error,
/// which follows with the connections to other machines.</para>
/// </summary>
/// <typeparam name="T">The type of the records.</typeparam>
/// <typeparam name="TDeserializer">The type of the deserializers.</typeparam>
public abstract class AbstractStreamTaskNetworkInput<T, TDeserializer> : IStreamTaskInput<T>
    where TDeserializer : class, IRecordDeserializer<IDeserializationDelegate<StreamElement>>
{
    private readonly IDeserializationDelegate<StreamElement> _deserializationDelegate;

    private readonly Dictionary<InputChannelInfo, TDeserializer> _recordDeserializers;

    private readonly Dictionary<InputChannelInfo, int> _flattenedChannelIndices = [];

    /// <summary>Valve that controls how watermarks and watermark statuses are forwarded.</summary>
    private readonly StatusWatermarkValve _statusWatermarkValve;

    private readonly RecordAttributesCombiner _recordAttributesCombiner;

    private readonly Func<bool> _canEmitBatchOfRecords;

    private InputChannelInfo? _lastChannel;

    private TDeserializer? _currentRecordDeserializer;

    /// <param name="checkpointedInputGate">The gate that the records come from.</param>
    /// <param name="inputSerializer">Reads the records.</param>
    /// <param name="statusWatermarkValve">Combines the watermarks of the channels.</param>
    /// <param name="inputIndex">The index of this input.</param>
    /// <param name="recordDeserializers">One deserializer for each channel.</param>
    /// <param name="canEmitBatchOfRecords">Whether to go on with the next record right away, before the task
    /// looks for other work.</param>
    protected AbstractStreamTaskNetworkInput(
        CheckpointedInputGate checkpointedInputGate,
        TypeSerializer<T> inputSerializer,
        StatusWatermarkValve statusWatermarkValve,
        int inputIndex,
        Dictionary<InputChannelInfo, TDeserializer> recordDeserializers,
        Func<bool> canEmitBatchOfRecords)
    {
        CheckpointedInputGate = checkpointedInputGate;
        _deserializationDelegate = new NonReusingDeserializationDelegate<StreamElement>(
            new StreamElementSerializer<T>(inputSerializer));
        foreach (InputChannelInfo channelInfo in checkpointedInputGate.GetChannelInfos())
        {
            _flattenedChannelIndices[channelInfo] = _flattenedChannelIndices.Count;
        }

        _statusWatermarkValve = statusWatermarkValve;
        InputIndex = inputIndex;
        _recordDeserializers = recordDeserializers;
        _canEmitBatchOfRecords = canEmitBatchOfRecords;
        _recordAttributesCombiner = new RecordAttributesCombiner(checkpointedInputGate.NumberOfInputChannels);
    }

    protected CheckpointedInputGate CheckpointedInputGate { get; }

    /// <summary>The deserializers of the channels that have not ended.</summary>
    protected IReadOnlyDictionary<InputChannelInfo, TDeserializer> RecordDeserializers =>
        _recordDeserializers;

    public int InputIndex { get; }

    public DataInputStatus EmitNext(IDataOutput<T> output)
    {
        while (true)
        {
            // get the stream element from the deserializer
            if (_currentRecordDeserializer is not null)
            {
                DeserializationResult result;
                try
                {
                    result = _currentRecordDeserializer.GetNextRecord(_deserializationDelegate);
                }
                catch (IOException e)
                {
                    throw new IOException($"Can't get next record for channel {_lastChannel}", e);
                }

                if (result.IsBufferConsumed())
                {
                    _currentRecordDeserializer = null;
                }

                if (result.IsFullRecord())
                {
                    bool breakBatchEmitting = ProcessElement(_deserializationDelegate.Instance, output);
                    if (_canEmitBatchOfRecords() && !breakBatchEmitting)
                    {
                        continue;
                    }

                    return DataInputStatus.MoreAvailable;
                }
            }

            if (CheckpointedInputGate.PollNext() is not { } bufferOrEvent)
            {
                return CheckpointedInputGate.IsFinished
                    ? DataInputStatus.EndOfInput
                    : DataInputStatus.NothingAvailable;
            }

            // return to the mailbox after receiving a checkpoint barrier to avoid processing of data after
            // the barrier before checkpoint is performed for unaligned checkpoint mode
            if (bufferOrEvent.IsBuffer)
            {
                ProcessBuffer(bufferOrEvent);
            }
            else
            {
                DataInputStatus status = ProcessEvent(bufferOrEvent);
                if (status != DataInputStatus.MoreAvailable || !_canEmitBatchOfRecords())
                {
                    return status;
                }
            }
        }
    }

    /// <summary>Process the given stream element and returns whether to stop processing and return from the
    /// <see cref="EmitNext"/> method so that it is invoked again right after processing the element to allow
    /// behavior change in the <see cref="EmitNext"/> method. For example, its behavior may need to change
    /// right after process a <see cref="RecordAttributes"/>.</summary>
    private bool ProcessElement(StreamElement streamElement, IDataOutput<T> output)
    {
        switch (streamElement)
        {
            case StreamRecord<T> streamRecord:
                output.EmitRecord(streamRecord);
                return false;
            case Watermark watermark:
                _statusWatermarkValve.InputWatermark(watermark, LastChannelIndex, output);
                return false;
            case LatencyMarker latencyMarker:
                output.EmitLatencyMarker(latencyMarker);
                return false;
            case WatermarkStatus watermarkStatus:
                _statusWatermarkValve.InputWatermarkStatus(watermarkStatus, LastChannelIndex, output);
                return false;
            case RecordAttributes recordAttributes:
                _recordAttributesCombiner.InputRecordAttributes(recordAttributes, LastChannelIndex, output);
                return true;
            default:
                throw new NotSupportedException("Unknown type of StreamElement");
        }
    }

    /// <summary>The index of the last channel that sent data, among the channels of all gates.</summary>
    private int LastChannelIndex => _flattenedChannelIndices[_lastChannel!];

    private DataInputStatus ProcessEvent(BufferOrEvent bufferOrEvent)
    {
        // Event received
        switch (bufferOrEvent.Event)
        {
            case EndOfData:
                return CheckpointedInputGate.HasReceivedEndOfData() switch
                {
                    EndOfDataStatus.Drained => DataInputStatus.EndOfData,
                    EndOfDataStatus.Stopped => DataInputStatus.Stopped,
                    _ => DataInputStatus.MoreAvailable,
                };
            case EndOfPartitionEvent:
                // release the record deserializer immediately,
                // which is very valuable in case of bounded stream
                ReleaseDeserializer(bufferOrEvent.ChannelInfo);
                return CheckpointedInputGate.IsFinished
                    ? DataInputStatus.EndOfInput
                    : DataInputStatus.MoreAvailable;
            case EndOfOutputChannelStateEvent when CheckpointedInputGate.AllChannelsRecovered:
                return DataInputStatus.EndOfRecovery;
            case WatermarkEvent watermarkEvent:
                throw new NotSupportedException(
                    $"There is no declaration of the watermark {watermarkEvent.Watermark.Identifier}.");
            default:
                return DataInputStatus.MoreAvailable;
        }
    }

    private void ProcessBuffer(BufferOrEvent bufferOrEvent)
    {
        _lastChannel = bufferOrEvent.ChannelInfo;
        _currentRecordDeserializer = GetActiveDeserializer(bufferOrEvent.ChannelInfo)
            ?? throw new InvalidOperationException("currentRecordDeserializer has already been released");

        _currentRecordDeserializer.SetNextBuffer(bufferOrEvent.Buffer!);
    }

    protected virtual TDeserializer? GetActiveDeserializer(InputChannelInfo channelInfo) =>
        _recordDeserializers.GetValueOrDefault(channelInfo);

    public Task GetAvailableFuture() =>
        _currentRecordDeserializer is not null
            ? IAvailabilityProvider.Available
            : CheckpointedInputGate.GetAvailableFuture();

    public abstract Task PrepareSnapshot(IChannelStateWriter channelStateWriter, long checkpointId);

    /// <summary>
    /// Releases the deserializers.
    ///
    /// <para>WARNING: throwing an exception from this method might fail Task closing procedure and terminate
    /// the TM</para>
    /// </summary>
    public virtual void Dispose()
    {
        GC.SuppressFinalize(this);
        IOUtils.RunAll(
            [.. _recordDeserializers.Keys.Select(channel => (Action)(() => ReleaseDeserializer(channel)))]);
    }

    /// <summary>Recycles the buffer of the deserializer and clears it.</summary>
    protected void ReleaseDeserializer(InputChannelInfo channelInfo)
    {
        if (_recordDeserializers.TryGetValue(channelInfo, out TDeserializer? deserializer))
        {
            deserializer.Clear();
            _recordDeserializers.Remove(channelInfo);
        }
    }
}
