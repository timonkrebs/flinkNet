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

using FlinkNet.Core.Io;
using FlinkNet.Runtime.Checkpoint.Channel;
using FlinkNet.Runtime.Io.Network.Api.Serialization;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;

namespace FlinkNet.Runtime.Io.Network.Api.Reader;

/// <summary>
/// A record-oriented reader.
///
/// <para>This abstract base class is used by both the mutable and immutable record readers.</para>
/// </summary>
/// <typeparam name="T">The type of the record that can be read with this record reader.</typeparam>
public abstract class AbstractRecordReader<T> : AbstractReader
    where T : IIOReadableWritable
{
    /// <summary>There is one deserializer per input channel.</summary>
    private readonly Dictionary<InputChannelInfo, IRecordDeserializer<T>> _recordDeserializers;

    /// <summary>The deserializers that still have a part of a record.</summary>
    private readonly HashSet<IRecordDeserializer<T>> _partialData = [];

    private IRecordDeserializer<T>? _currentRecordDeserializer;

    private bool _finishedStateReading;

    private bool _requestedPartitions;

    private bool _isFinished;

    /// <summary>Creates a new AbstractRecordReader that de-serializes records from the given input gate and
    /// can spill partial records to disk, if they grow large.</summary>
    /// <param name="inputGate">The input gate to read from.</param>
    /// <param name="tmpDirectories">The temp directories. Used for spilling if the reader concurrently
    /// reconstructs multiple large records.</param>
    protected AbstractRecordReader(InputGate inputGate, string[] tmpDirectories)
        : base(inputGate)
    {
        _recordDeserializers = inputGate.GetChannelInfos().ToDictionary(
            channelInfo => channelInfo,
            IRecordDeserializer<T> (_) => new SpillingAdaptiveSpanningRecordDeserializer<T>(tmpDirectories));
    }

    protected bool GetNextRecord(T target)
    {
        // This is the only unified way for launching partition request for batch jobs.
        if (!_finishedStateReading)
        {
            InputGate.FinishReadRecoveredState();
            _finishedStateReading = true;
        }

        if (!_requestedPartitions)
        {
            while (!InputGate.GetStateConsumedFuture().IsCompleted)
            {
                if (InputGate.PollNext() is not null)
                {
                    throw new InvalidOperationException(
                        "There is unexpected data before the partitions are requested.");
                }
            }
            InputGate.SetChannelStateWriter(IChannelStateWriter.NoOp);
            InputGate.RequestPartitions();
            _requestedPartitions = true;
        }

        if (_isFinished)
        {
            return false;
        }

        while (true)
        {
            if (_currentRecordDeserializer is not null)
            {
                DeserializationResult result = _currentRecordDeserializer.GetNextRecord(target);

                if (result.IsBufferConsumed())
                {
                    _partialData.Remove(_currentRecordDeserializer);
                    _currentRecordDeserializer = null;
                }

                if (result.IsFullRecord())
                {
                    return true;
                }
            }

            BufferOrEvent bufferOrEvent = InputGate.GetNext()
                ?? throw new InvalidOperationException("The input has ended unexpectedly.");
            IRecordDeserializer<T> recordDeserializer = _recordDeserializers[bufferOrEvent.ChannelInfo];

            if (bufferOrEvent.IsBuffer)
            {
                _currentRecordDeserializer = recordDeserializer;
                _currentRecordDeserializer.SetNextBuffer(bufferOrEvent.Buffer);
                _partialData.Add(_currentRecordDeserializer);
            }
            else
            {
                // sanity check for leftover data in deserializers. events should only come between
                // records, not in the middle of a fragment
                if (_partialData.Contains(recordDeserializer))
                {
                    throw new IOException(
                        $"Received an event in channel {bufferOrEvent.ChannelInfo} while still having data "
                            + "from a record. This indicates broken serialization logic. If you are using "
                            + "custom serialization code (Writable or Value types), check their "
                            + "serialization routines.");
                }

                if (HandleEvent(bufferOrEvent.Event!))
                {
                    if (InputGate.IsFinished)
                    {
                        _isFinished = true;
                        return false;
                    }
                    if (HasReachedEndOfSuperstep)
                    {
                        return false;
                    }
                    // else: More data is coming...
                }
            }
        }
    }

    public void ClearBuffers()
    {
        foreach (IRecordDeserializer<T> deserializer in _recordDeserializers.Values)
        {
            deserializer.Clear();
        }
    }
}
