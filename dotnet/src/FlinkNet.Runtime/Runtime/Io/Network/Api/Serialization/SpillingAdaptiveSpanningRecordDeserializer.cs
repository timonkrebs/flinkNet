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
using FlinkNet.Core.Memory;
using FlinkNet.Runtime.Io.Network.Buffers;

namespace FlinkNet.Runtime.Io.Network.Api.Serialization;

/// <summary>
/// Reads records from buffers. A record can span several buffers: its bytes are gathered in memory, or in a
/// temporary file if the record is large.
/// </summary>
/// <typeparam name="T">The type of the record to be deserialized.</typeparam>
public class SpillingAdaptiveSpanningRecordDeserializer<T> : IRecordDeserializer<T>
    where T : IIOReadableWritable
{
    public const int DefaultThresholdForSpilling = 5 * 1024 * 1024; // 5 MiBytes
    public const int DefaultFileBufferSize = 2 * 1024 * 1024;

    private const int MinThresholdForSpilling = 100 * 1024; // 100 KiBytes
    private const int MinFileBufferSize = 50 * 1024; // 50 KiBytes

    private readonly NonSpanningWrapper _nonSpanningWrapper;

    private readonly SpanningWrapper _spanningWrapper;

    private IBuffer? _currentBuffer;

    public SpillingAdaptiveSpanningRecordDeserializer(
        string[] tmpDirectories,
        int thresholdForSpilling = DefaultThresholdForSpilling,
        int fileBufferSize = DefaultFileBufferSize)
    {
        _nonSpanningWrapper = new NonSpanningWrapper();
        _spanningWrapper = new SpanningWrapper(
            tmpDirectories,
            Math.Max(thresholdForSpilling, MinThresholdForSpilling),
            Math.Max(fileBufferSize, MinFileBufferSize));
    }

    public void SetNextBuffer(IBuffer buffer)
    {
        _currentBuffer = buffer;

        int offset = buffer.MemorySegmentOffset;
        MemorySegment segment = buffer.MemorySegment;
        int numBytes = buffer.Size;

        // check if some spanning record deserialization is pending
        if (_spanningWrapper.NumGatheredBytes > 0)
        {
            _spanningWrapper.AddNextChunkFromMemorySegment(segment, offset, numBytes);
        }
        else
        {
            _nonSpanningWrapper.InitializeFromMemorySegment(segment, offset, numBytes + offset);
        }
    }

    public IEnumerator<IBuffer> GetUnconsumedBuffer() =>
        _nonSpanningWrapper.HasRemaining
            ? _nonSpanningWrapper.GetUnconsumedSegment()
            : _spanningWrapper.GetUnconsumedSegment();

    public DeserializationResult GetNextRecord(T target)
    {
        // always check the non-spanning wrapper first.
        // this should be the majority of the cases for small records
        // for large records, this portion of the work is very small in comparison anyways

        DeserializationResult result = ReadNextRecord(target);
        if (result.IsBufferConsumed())
        {
            _currentBuffer!.RecycleBuffer();
            _currentBuffer = null;
        }
        return result;
    }

    private DeserializationResult ReadNextRecord(T target)
    {
        if (_nonSpanningWrapper.HasCompleteLength)
        {
            return ReadNonSpanningRecord(target);
        }
        else if (_nonSpanningWrapper.HasRemaining)
        {
            _spanningWrapper.TransferLengthFrom(_nonSpanningWrapper);
            return DeserializationResult.PartialRecord;
        }
        else if (_spanningWrapper.HasFullRecord)
        {
            target.Read(_spanningWrapper.InputView);
            _spanningWrapper.TransferLeftOverTo(_nonSpanningWrapper);
            return _nonSpanningWrapper.HasRemaining
                ? DeserializationResult.IntermediateRecordFromBuffer
                : DeserializationResult.LastRecordFromBuffer;
        }
        else
        {
            return DeserializationResult.PartialRecord;
        }
    }

    private DeserializationResult ReadNonSpanningRecord(T target)
    {
        // following three calls to _nonSpanningWrapper from object oriented design would be better to
        // encapsulate inside _nonSpanningWrapper, but then NonSpanningWrapper.ReadInto equivalent would have
        // to return a tuple of DeserializationResult and recordLen, which would affect performance too much
        int recordLen = _nonSpanningWrapper.ReadInt();
        if (_nonSpanningWrapper.CanReadRecord(recordLen))
        {
            return _nonSpanningWrapper.ReadInto(target);
        }
        else
        {
            _spanningWrapper.TransferFrom(_nonSpanningWrapper, recordLen);
            return DeserializationResult.PartialRecord;
        }
    }

    public void Clear()
    {
        if (_currentBuffer is { IsRecycled: false })
        {
            _currentBuffer.RecycleBuffer();
            _currentBuffer = null;
        }
        _nonSpanningWrapper.Clear();
        _spanningWrapper.Clear();
    }
}
