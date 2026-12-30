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

using System.Buffers.Binary;
using FlinkNet.Core.Fs;
using FlinkNet.Core.Memory;
using FlinkNet.Runtime.Io.Disk;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Util;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Runtime.Io.Network.Api.Serialization;

/// <summary>Gathers the bytes of a record that spans several buffers.</summary>
internal sealed class SpanningWrapper
{
    private const int LengthBytes = NonSpanningWrapper.LengthBytes;

    private const FileShare ShareWithAll = FileShare.ReadWrite | FileShare.Delete;

    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(SpanningWrapper));

    private readonly byte[] _initialBuffer = new byte[1024];

    private readonly DataInputDeserializer _serializationReadBuffer = new();

    private readonly byte[] _lengthBuffer = new byte[LengthBytes];

    private readonly int _thresholdForSpilling;

    private readonly int _fileBufferSize;

    private string[] _tempDirs;

    /// <summary>The number of bytes in the length buffer. It is 0 as soon as the length is known.</summary>
    private int _lengthBytesRead;

    private FileStream? _spillingChannel;

    private byte[] _buffer;

    private int _recordLength = -1;

    private int _accumulatedRecordBytes;

    private MemorySegment? _leftOverData;

    private int _leftOverStart;

    private int _leftOverLimit;

    private RefCountedFile? _spillFile;

    private DataInputViewStreamWrapper? _spillFileReader;

    internal SpanningWrapper(string[] tempDirectories, int threshold, int fileBufferSize)
    {
        _tempDirs = tempDirectories;
        _buffer = _initialBuffer;
        _thresholdForSpilling = threshold;
        _fileBufferSize = fileBufferSize;
    }

    internal bool HasFullRecord => _recordLength >= 0 && _accumulatedRecordBytes >= _recordLength;

    internal int NumGatheredBytes =>
        _accumulatedRecordBytes + (_recordLength >= 0 ? LengthBytes : _lengthBytesRead);

    internal IDataInputView InputView => (IDataInputView?)_spillFileReader ?? _serializationReadBuffer;

    private bool IsAboveSpillingThreshold => _recordLength > _thresholdForSpilling;

    private bool IsReadingLength => _lengthBytesRead > 0;

    /// <summary>Copies the first bytes of the length and transfers the "ownership" (i.e. clears the passed
    /// wrapper).</summary>
    internal void TransferLengthFrom(NonSpanningWrapper partial)
    {
        ReadOnlySpan<byte> bytes = partial.GetRemaining();
        bytes.CopyTo(_lengthBuffer.AsSpan(_lengthBytesRead));
        _lengthBytesRead += bytes.Length;
        partial.Clear();
    }

    /// <summary>Copies the data and transfers the "ownership" (i.e. clears the passed wrapper).</summary>
    internal void TransferFrom(NonSpanningWrapper partial, int nextRecordLength)
    {
        UpdateLength(nextRecordLength);
        ReadOnlySpan<byte> bytes = partial.GetRemaining();
        if (_spillingChannel is null)
        {
            bytes.CopyTo(_buffer);
        }
        else
        {
            _spillingChannel.Write(bytes);
        }
        _accumulatedRecordBytes = bytes.Length;
        partial.Clear();
    }

    internal void AddNextChunkFromMemorySegment(MemorySegment segment, int offset, int numBytes)
    {
        int limit = offset + numBytes;
        int numBytesRead = IsReadingLength ? ReadLength(segment, offset, numBytes) : 0;
        offset += numBytesRead;
        numBytes -= numBytesRead;
        if (numBytes == 0)
        {
            return;
        }

        int toCopy = Math.Min(_recordLength - _accumulatedRecordBytes, numBytes);
        if (toCopy > 0)
        {
            CopyFromSegment(segment, offset, toCopy);
        }
        if (numBytes > toCopy)
        {
            _leftOverData = segment;
            _leftOverStart = offset + toCopy;
            _leftOverLimit = limit;
        }
    }

    private void CopyFromSegment(MemorySegment segment, int offset, int length)
    {
        Span<byte> bytes = segment.AsSpan(offset, length);
        if (_spillingChannel is null)
        {
            bytes.CopyTo(_buffer.AsSpan(_accumulatedRecordBytes));
            _accumulatedRecordBytes += length;
            if (HasFullRecord)
            {
                _serializationReadBuffer.SetBuffer(_buffer, 0, _recordLength);
            }
        }
        else
        {
            _spillingChannel.Write(bytes);
            _accumulatedRecordBytes += length;
            if (HasFullRecord)
            {
                _spillingChannel.Dispose();
                _spillFileReader = new DataInputViewStreamWrapper(
                    new FileStream(
                        _spillFile!.File, FileMode.Open, FileAccess.Read, ShareWithAll, _fileBufferSize));
            }
        }
    }

    private int ReadLength(MemorySegment segment, int segmentPosition, int segmentRemaining)
    {
        int bytesToRead = Math.Min(LengthBytes - _lengthBytesRead, segmentRemaining);
        segment.Get(segmentPosition, _lengthBuffer, _lengthBytesRead, bytesToRead);
        _lengthBytesRead += bytesToRead;
        if (_lengthBytesRead == LengthBytes)
        {
            UpdateLength(BinaryPrimitives.ReadInt32BigEndian(_lengthBuffer));
        }
        return bytesToRead;
    }

    private void UpdateLength(int length)
    {
        _lengthBytesRead = 0;
        _recordLength = length;
        if (IsAboveSpillingThreshold)
        {
            _spillingChannel = CreateSpillingChannel();
        }
        else
        {
            EnsureBufferCapacity(length);
            if (length == 0)
            {
                // PORT NOTE: a record without bytes is complete now. Java doesn't set the buffer, so that
                // reading 0 bytes of it fails with a NullPointerException.
                _serializationReadBuffer.SetBuffer(_buffer, 0, 0);
            }
        }
    }

    internal IEnumerator<IBuffer> GetUnconsumedSegment()
    {
        if (IsReadingLength)
        {
            return NonSpanningWrapper.SingleBufferIterator(
                MemorySegmentFactory.WrapCopy(_lengthBuffer, 0, _lengthBytesRead));
        }
        else if (IsAboveSpillingThreshold)
        {
            return CreateSpilledDataIterator();
        }
        else if (_recordLength == -1)
        {
            return CloseableIterators.Empty<IBuffer>(); // no remaining partial length or data
        }
        else
        {
            return NonSpanningWrapper.SingleBufferIterator(CopyDataBuffer());
        }
    }

    // PORT NOTE: Java can only copy the leftover data from memory on the heap. It fails for network buffers,
    // which are not on the heap.
    private IEnumerator<IBuffer> CreateSpilledDataIterator() =>
        CloseableIterators.Flatten(
            NonSpanningWrapper.SingleBufferIterator(MemorySegmentFactory.WrapInt(_recordLength)),
            new FileBasedBufferIterator(
                _spillFile!, Math.Min(_accumulatedRecordBytes, _recordLength), _fileBufferSize),
            _leftOverData is null
                ? CloseableIterators.Empty<IBuffer>()
                : NonSpanningWrapper.SingleBufferIterator(
                    MemorySegmentFactory.Wrap(GetLeftOver().ToArray())));

    private MemorySegment CopyDataBuffer()
    {
        ReadOnlySpan<byte> leftOver = GetLeftOver();
        byte[] unconsumed = new byte[LengthBytes + _accumulatedRecordBytes + leftOver.Length];
        BinaryPrimitives.WriteInt32BigEndian(unconsumed, _recordLength);
        _buffer.AsSpan(0, _accumulatedRecordBytes).CopyTo(unconsumed.AsSpan(LengthBytes));
        leftOver.CopyTo(unconsumed.AsSpan(LengthBytes + _accumulatedRecordBytes));
        return MemorySegmentFactory.Wrap(unconsumed);
    }

    private ReadOnlySpan<byte> GetLeftOver() =>
        _leftOverData is null ? [] : _leftOverData.AsSpan(_leftOverStart, _leftOverLimit - _leftOverStart);

    /// <summary>Copies the leftover data and transfers the "ownership" (i.e. clears this wrapper).</summary>
    internal void TransferLeftOverTo(NonSpanningWrapper nonSpanningWrapper)
    {
        nonSpanningWrapper.Clear();
        if (_leftOverData is not null)
        {
            nonSpanningWrapper.InitializeFromMemorySegment(_leftOverData, _leftOverStart, _leftOverLimit);
        }
        Clear();
    }

    internal void Clear()
    {
        _buffer = _initialBuffer;
        _serializationReadBuffer.ReleaseArrays();

        _recordLength = -1;
        _lengthBytesRead = 0;
        _leftOverData = null;
        _leftOverStart = 0;
        _leftOverLimit = 0;
        _accumulatedRecordBytes = 0;

        if (_spillFile is not null)
        {
            IOUtils.CloseQuietly(_spillingChannel);
            IOUtils.CloseQuietly(_spillFileReader);
            _spillFile.Release();
        }

        _spillingChannel = null;
        _spillFileReader = null;
        _spillFile = null;
    }

    private void EnsureBufferCapacity(int minLength)
    {
        if (_buffer.Length < minLength)
        {
            byte[] newBuffer = new byte[Math.Max(minLength, _buffer.Length * 2)];
            _buffer.AsSpan(0, _accumulatedRecordBytes).CopyTo(newBuffer);
            _buffer = newBuffer;
        }
    }

    private FileStream CreateSpillingChannel()
    {
        if (_spillFile is not null)
        {
            throw new InvalidOperationException("Spilling file already exists.");
        }

        // try to find a unique file name for the spilling channel
        const int MaxAttempts = 10;
        int initialDirIndex = Random.Shared.Next(_tempDirs.Length);
        for (int attempt = 0; attempt < MaxAttempts; attempt++)
        {
            int dirIndex = (initialDirIndex + attempt) % _tempDirs.Length;
            string directory = _tempDirs[dirIndex];
            string file = System.IO.Path.Combine(directory, RandomString() + ".inputchannel");
            try
            {
                // the bytes have to be in the file immediately, because others can read it at the same time
                var channel =
                    new FileStream(file, FileMode.CreateNew, FileAccess.Write, ShareWithAll, bufferSize: 0);
                _spillFile = new RefCountedFile(file);
                return channel;
            }
            catch (Exception e) when (e is IOException or UnauthorizedAccessException && !File.Exists(file))
            {
                // if there is no tempDir left to try
                if (_tempDirs.Length <= 1)
                {
                    throw;
                }
                Log.LogWarning(
                    e,
                    "Caught an IOException when creating spill file: {Directory}. Attempt {Attempt}",
                    directory,
                    attempt);
                _tempDirs = _tempDirs.Where((_, index) => index != dirIndex).ToArray();
            }
            catch (IOException)
            {
                // the file already exists, so try another name
            }
        }

        throw new IOException(
            $"Could not find a unique file channel name in '[{string.Join(", ", _tempDirs)}]' for spilling "
                + "large records during deserialization.");
    }

    private static string RandomString()
    {
        Span<byte> bytes = stackalloc byte[20];
        Random.Shared.NextBytes(bytes);
        return StringUtils.ByteToHexString(bytes.ToArray());
    }
}
