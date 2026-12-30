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
using FlinkNet.Core.Memory;
using FlinkNet.Runtime.Io.Network.Api.Serialization;
using FlinkNet.Runtime.Io.Network.Buffers;
using Xunit;

namespace FlinkNet.Tests.Runtime.Io.Network.Api.Serialization;

/// <summary><see cref="SpanningWrapper"/> test.</summary>
public sealed class SpanningWrapperTest : IDisposable
{
    private readonly Random _random = new(42);

    private readonly string _folder = Directory.CreateTempSubdirectory("spanning-wrapper").FullName;

    public void Dispose() => Directory.Delete(_folder, recursive: true);

    [Theory]
    [InlineData(false)]
    [InlineData(true)] // not in Java, which can't copy the leftover data then
    public void TestLargeUnconsumedSegment(bool offHeap)
    {
        const int recordLen = 100;
        const int firstChunk = (int)(recordLen * .9);
        const int spillingThreshold = (int)(firstChunk * .9);

        byte[] record1 = RecordBytes(recordLen);
        byte[] record2 = RecordBytes(recordLen * 2);

        // The second directory doesn't exist.
        var spanningWrapper = new SpanningWrapper(
            [_folder, Path.Combine(_folder, "pathdonotexit")], spillingThreshold, recordLen);
        spanningWrapper.TransferFrom(WrapNonSpanning(record1, firstChunk), recordLen);
        spanningWrapper.AddNextChunkFromMemorySegment(
            MemorySegmentFactory.Wrap(record1),
            firstChunk,
            recordLen - firstChunk + NonSpanningWrapper.LengthBytes);
        MemorySegment segment = offHeap
            ? MemorySegmentFactory.AllocateUnpooledOffHeapMemory(record2.Length)
            : MemorySegmentFactory.AllocateUnpooledSegment(record2.Length);
        segment.Put(0, record2);
        spanningWrapper.AddNextChunkFromMemorySegment(segment, 0, record2.Length);

        using (IEnumerator<IBuffer> unconsumedSegment = spanningWrapper.GetUnconsumedSegment())
        {
            spanningWrapper.InputView.ReadFully(new byte[recordLen], 0, recordLen); // read out from file
            spanningWrapper.TransferLeftOverTo(new NonSpanningWrapper()); // clear any leftover
            spanningWrapper.TransferFrom(
                WrapNonSpanning(RecordBytes(recordLen), recordLen), recordLen); // overwrite with new data

            Assert.Equal(record1.Concat(record2), ToByteArray(unconsumedSegment));
        }

        // nobody needs the files anymore
        spanningWrapper.Clear();
        Assert.Empty(Directory.GetFileSystemEntries(_folder));
    }

    /// <summary>Not in Java.</summary>
    [Theory]
    [InlineData(100, 0)]
    [InlineData(101, 1)]
    public void TestThresholdForSpilling(int recordLength, int numberOfFiles)
    {
        var spanningWrapper = new SpanningWrapper([_folder], threshold: 100, fileBufferSize: 100);
        spanningWrapper.TransferFrom(WrapNonSpanning(RecordBytes(recordLength), 50), recordLength);

        Assert.Equal(numberOfFiles, Directory.GetFiles(_folder).Length);

        // the file is not needed anymore, although the record is not complete
        spanningWrapper.Clear();
        Assert.Empty(Directory.GetFiles(_folder));
        Assert.Equal(0, spanningWrapper.NumGatheredBytes);
        Assert.False(spanningWrapper.HasFullRecord);
    }

    /// <summary>Not in Java: directories that don't exist are skipped, wherever the search starts.</summary>
    [Fact]
    public void TestMissingDirectories()
    {
        string missing = Path.Combine(_folder, "missing");
        for (int i = 0; i < 30; i++)
        {
            var spanningWrapper = new SpanningWrapper([missing + 1, missing + 2, _folder, missing + 3], 1, 1);
            spanningWrapper.TransferFrom(WrapNonSpanning(RecordBytes(10), 6), 10);
            Assert.Single(Directory.GetFiles(_folder));
            spanningWrapper.Clear();
        }

        var withoutDirectory = new SpanningWrapper([missing + 1, missing + 2], 1, 1);
        Assert.ThrowsAny<IOException>(
            () => withoutDirectory.TransferFrom(WrapNonSpanning(RecordBytes(10), 6), 10));
    }

    private byte[] RecordBytes(int recordLen)
    {
        byte[] inputData = new byte[recordLen + NonSpanningWrapper.LengthBytes];
        _random.NextBytes(inputData);
        BinaryPrimitives.WriteInt32BigEndian(inputData, recordLen);
        return inputData;
    }

    private static NonSpanningWrapper WrapNonSpanning(byte[] bytes, int len)
    {
        var nonSpanningWrapper = new NonSpanningWrapper();
        nonSpanningWrapper.InitializeFromMemorySegment(MemorySegmentFactory.Wrap(bytes), 0, len);
        nonSpanningWrapper.ReadInt(); // emulate read length performed in getNextRecord to move position
        return nonSpanningWrapper;
    }

    private static byte[] ToByteArray(IEnumerator<IBuffer> unconsumed)
    {
        var bytes = new List<byte>();
        while (unconsumed.MoveNext())
        {
            bytes.AddRange(unconsumed.Current.GetReadableSpan().ToArray());
            unconsumed.Current.RecycleBuffer();
        }
        return [.. bytes];
    }
}
