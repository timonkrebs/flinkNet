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

using System.Runtime.InteropServices;
using FlinkNet.Core.Io;
using FlinkNet.Core.Memory;
using FlinkNet.Runtime.Io.Network.Api.Serialization;
using FlinkNet.Runtime.Io.Network.Api.Writer;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Tests.Runtime.Io.Network.Buffers;
using FlinkNet.Tests.Runtime.Io.Network.Serialization.Types;
using FlinkNet.Tests.Runtime.Io.Network.Util;
using FlinkNet.Tests.TestUtils.Serialization.Types;
using FlinkNet.Types;
using Xunit;

namespace FlinkNet.Tests.Runtime.Io.Network.Api.Serialization;

/// <summary>Tests for the <see cref="SpillingAdaptiveSpanningRecordDeserializer{T}"/>.</summary>
public sealed class SpanningRecordSerializationTest : IDisposable
{
    private readonly Random _random = new(42);

    private readonly string _tempFolder = Directory.CreateTempSubdirectory("spanning-records").FullName;

    public void Dispose() => Directory.Delete(_tempFolder, recursive: true);

    [Fact]
    public void TestIntRecordsSpanningMultipleSegments() => TestSerializationRoundTrip(RandomInts(10), 1);

    [Fact]
    public void TestIntRecordsWithAlignedBuffers() => TestSerializationRoundTrip(RandomInts(64), 64);

    [Fact]
    public void TestIntRecordsWithUnalignedBuffers() => TestSerializationRoundTrip(RandomInts(248), 31);

    [Fact]
    public void TestRandomRecords() =>
        TestSerializationRoundTrip(ISerializationTestType.RandomRecords(10000, _random), 127);

    [Fact]
    public void TestHandleMixedLargeRecords()
    {
        var large = new LargeObjectType();
        var small = new IntType();
        TestSerializationRoundTrip(
            Enumerable.Range(0, 9).Select(i => i % 2 == 0 ? small : large.GetRandom(_random)), 32 * 1024);
        Assert.Empty(Directory.GetFileSystemEntries(_tempFolder));
    }

    // -------------------------------------------------------------------------------------------------------

    private IEnumerable<ISerializationTestType> RandomInts(int numElements) =>
        Enumerable.Range(0, numElements).Select(_ => new IntType().GetRandom(_random));

    private SpillingAdaptiveSpanningRecordDeserializer<ISerializationTestType> CreateDeserializer() =>
        new([_tempFolder]);

    /// <summary>Iterates over the provided records and tests whether
    /// <see cref="RecordWriter.SerializeRecord"/> and <see cref="IRecordDeserializer{T}"/> interact as
    /// expected.</summary>
    /// <param name="records">records to test</param>
    /// <param name="segmentSize">size for the <see cref="MemorySegment"/></param>
    private void TestSerializationRoundTrip(IEnumerable<ISerializationTestType> records, int segmentSize)
    {
        IRecordDeserializer<ISerializationTestType> deserializer = CreateDeserializer();
        var serializer = new DataOutputSerializer(128);
        var serializedRecords = new Queue<ISerializationTestType>();

        // ---------------------------------------------------------------------------------------------------

        ReadOnlySpan<byte> none = [];
        BufferAndSerializerResult serializationResult = SetNextBufferForSerializer(ref none, segmentSize);

        int numRecords = 0;
        foreach (ISerializationTestType record in records)
        {
            serializedRecords.Enqueue(record);
            numRecords++;

            // serialize record
            serializer.Clear();
            ReadOnlySpan<byte> serializedRecord = RecordWriter.SerializeRecord(serializer, record);
            serializedRecord =
                serializedRecord[serializationResult.BufferBuilder.AppendAndCommit(serializedRecord)..];
            if (serializationResult.BufferBuilder.IsFull)
            {
                // buffer is full => start deserializing
                deserializer.SetNextBuffer(serializationResult.BuildBuffer());
                numRecords -= DeserializationUtils.DeserializeRecords(serializedRecords, deserializer);

                // move buffers as long as necessary (for long records)
                while ((serializationResult = SetNextBufferForSerializer(
                    ref serializedRecord, segmentSize)).IsFullBuffer)
                {
                    deserializer.SetNextBuffer(serializationResult.BuildBuffer());
                }
            }
            Assert.True(serializedRecord.IsEmpty);
        }

        // deserialize left over records
        deserializer.SetNextBuffer(serializationResult.BuildBuffer());
        while (serializedRecords.TryDequeue(out ISerializationTestType? expected))
        {
            ISerializationTestType actual = DeserializationUtils.CreateInstance(expected);
            Assert.True(deserializer.GetNextRecord(actual).IsFullRecord());
            Assert.Equal(expected, actual);
            numRecords--;
        }

        // assert that all records have been serialized and deserialized
        Assert.Equal(0, numRecords);
        deserializer.Clear();
    }

    /// <summary>Not in Java: the deserializer is cleared in the middle of a record, and then reads another
    /// one.</summary>
    /// <param name="size">The size of the first record. Large records are written to a file.</param>
    /// <param name="bytesBefore">The number of its bytes that the deserializer has got.</param>
    /// <param name="numberOfFiles">The number of files before the deserializer is cleared.</param>
    [Theory]
    [InlineData(10, 2, 0)]
    [InlineData(10, 8, 0)]
    [InlineData(90_000, 50_000, 0)]
    [InlineData(200_000, 2, 0)]
    [InlineData(200_000, 150_000, 1)]
    public void TestClearInTheMiddleOfARecord(int size, int bytesBefore, int numberOfFiles)
    {
        var deserializer = new SpillingAdaptiveSpanningRecordDeserializer<StringValue>(
            [_tempFolder], thresholdForSpilling: 1);
        deserializer.SetNextBuffer(ToBuffer(Serialize(new string('x', size))[..bytesBefore]));
        Assert.Equal(DeserializationResult.PartialRecord, deserializer.GetNextRecord(new StringValue()));
        Assert.Equal(numberOfFiles, Directory.GetFiles(_tempFolder).Length);

        deserializer.Clear();

        AssertCleared(deserializer);
    }

    /// <summary>Not in Java: the deserializer is cleared before it has read all records of a
    /// buffer.</summary>
    [Theory]
    [InlineData(0)]
    [InlineData(5)]
    public void TestClearWithUnreadRecords(int bytesBefore)
    {
        var deserializer = new SpillingAdaptiveSpanningRecordDeserializer<StringValue>([_tempFolder]);
        byte[] records = [.. Serialize("first"), .. Serialize("second")];
        if (bytesBefore > 0)
        {
            deserializer.SetNextBuffer(ToBuffer(records[..bytesBefore]));
            Assert.Equal(DeserializationResult.PartialRecord, deserializer.GetNextRecord(new StringValue()));
        }
        IBuffer buffer = ToBuffer(records[bytesBefore..]);
        deserializer.SetNextBuffer(buffer);
        Assert.Equal(
            DeserializationResult.IntermediateRecordFromBuffer,
            deserializer.GetNextRecord(new StringValue()));
        Assert.False(buffer.IsRecycled);

        deserializer.Clear();

        Assert.True(buffer.IsRecycled);
        AssertCleared(deserializer);
    }

    /// <summary>Not in Java: records of different sizes follow each other. Those with more than 100 KiB are
    /// written to files.</summary>
    [Theory]
    [InlineData(1000, 150_000, 1500, 0, 200_000, 100_001, 10, 110_000, 110_000, 3000)]
    [InlineData(1, 0, 1, 0, 0, 5, 0)]
    [InlineData(3, 0, 1, 0, 0, 5, 0)]
    [InlineData(4, 0, 1, 0, 0, 5, 0)]
    [InlineData(6, 0, 1, 0, 0, 5, 0)]
    public void TestRecordsOfDifferentSizes(int bufferSize, params int[] sizes)
    {
        BytesRecord[] records = [.. sizes.Select(size => new BytesRecord(new byte[size]))];
        var bytes = new List<byte>();
        foreach (BytesRecord record in records)
        {
            _random.NextBytes(record.Bytes);
            bytes.AddRange(RecordWriter.SerializeRecord(new DataOutputSerializer(128), record));
        }

        var deserializer = new SpillingAdaptiveSpanningRecordDeserializer<BytesRecord>(
            [_tempFolder], thresholdForSpilling: 1);
        int numRecords = 0;
        foreach (byte[] chunk in bytes.Chunk(bufferSize))
        {
            deserializer.SetNextBuffer(ToBuffer(chunk));
            DeserializationResult result = DeserializationResult.PartialRecord;
            while (numRecords < records.Length)
            {
                byte[] expected = records[numRecords].Bytes;
                var actual = new BytesRecord(new byte[expected.Length]);
                result = deserializer.GetNextRecord(actual);
                if (!result.IsFullRecord())
                {
                    break;
                }
                Assert.True(expected.AsSpan().SequenceEqual(actual.Bytes));
                numRecords++;
                if (result.IsBufferConsumed())
                {
                    break;
                }
            }
            Assert.True(result.IsBufferConsumed());
        }

        Assert.Equal(records.Length, numRecords);
        deserializer.Clear();
        Assert.Empty(Directory.GetFiles(_tempFolder));
    }

    private void AssertCleared(SpillingAdaptiveSpanningRecordDeserializer<StringValue> deserializer)
    {
        Assert.Empty(Directory.GetFiles(_tempFolder));
        using (IEnumerator<IBuffer> unconsumed = deserializer.GetUnconsumedBuffer())
        {
            Assert.False(unconsumed.MoveNext());
        }

        var record = new StringValue();
        deserializer.SetNextBuffer(ToBuffer(Serialize("next")));
        Assert.Equal(DeserializationResult.LastRecordFromBuffer, deserializer.GetNextRecord(record));
        Assert.Equal("next", record.ToString());
        deserializer.Clear();
    }

    private static byte[] Serialize(string record) =>
        RecordWriter.SerializeRecord(new DataOutputSerializer(128), new StringValue(record)).ToArray();

    private static NetworkBuffer ToBuffer(byte[] bytes) =>
        new(
            MemorySegmentFactory.Wrap(bytes),
            FreeingBufferRecycler.Instance,
            BufferDataType.DataBuffer,
            bytes.Length);

    /// <summary>Not in Java: a record can read its bytes in many ways, in a single buffer and in
    /// several.</summary>
    [Theory]
    [InlineData(256)]
    [InlineData(5)]
    public void TestEveryMethodOfTheInput(int bufferSize)
    {
        var deserializer = new SpillingAdaptiveSpanningRecordDeserializer<EveryMethodRecord>([_tempFolder]);
        byte[] bytes =
            RecordWriter.SerializeRecord(new DataOutputSerializer(128), new EveryMethodRecord()).ToArray();
        var actual = new EveryMethodRecord();
        DeserializationResult result = DeserializationResult.PartialRecord;
        foreach (byte[] chunk in bytes.Chunk(bufferSize))
        {
            Assert.Equal(DeserializationResult.PartialRecord, result);
            deserializer.SetNextBuffer(ToBuffer(chunk));
            result = deserializer.GetNextRecord(actual);
        }

        Assert.Equal(DeserializationResult.LastRecordFromBuffer, result);
        string? emptyLine = bufferSize > bytes.Length ? null : ""; // the same difference as in Java
        Assert.Equal(
            [
                true, 200, (short)-2, 65_000, 'x', 3, 4L, 5.5f, 6.5, "Zürich", "a line", emptyLine, 2,
                (byte)3, (byte)5, 2, (byte)8,
            ],
            actual.Values);
        Assert.Equal([0, 6, 7, 0], actual.Bytes);
    }

    /// <summary>Not in Java: a record can't read more bytes than there are.</summary>
    [Fact]
    public void TestReadTooMuch()
    {
        var results = new List<object>();
        Read(input => results.Add(input.SkipBytes(100)));
        Read(
            input =>
            {
                byte[] bytes = new byte[6];
                results.Add(input.Read(bytes));
                results.AddRange(bytes.Cast<object>());
            });
        Assert.Equal([4, 4, (byte)1, (byte)2, (byte)3, (byte)4, (byte)0, (byte)0], results);

        Assert.Throws<EndOfStreamException>(() => Read(input => input.SkipBytesToRead(5)));
        IOException exception = Assert.Throws<IOException>(() => Read(input => input.ReadLong()));
        Assert.StartsWith("Serializer consumed more bytes than the record had.", exception.Message);

        void Read(Action<IDataInputView> read)
        {
            var deserializer = new SpillingAdaptiveSpanningRecordDeserializer<ActionRecord>([_tempFolder]);
            deserializer.SetNextBuffer(ToBuffer([0, 0, 0, 4, 1, 2, 3, 4]));
            deserializer.GetNextRecord(new ActionRecord(read));
        }
    }

    [Fact]
    public void TestSmallRecordUnconsumedBuffer() =>
        TestUnconsumedBuffer(CreateDeserializer(), new IntType().GetRandom(_random), 1024);

    /// <summary>Test both for spanning records and for handling the length buffer, that's why it's going byte
    /// by byte.</summary>
    [Fact]
    public void TestSpanningRecordUnconsumedBuffer() =>
        TestUnconsumedBuffer(CreateDeserializer(), new IntType().GetRandom(_random), 1);

    [Fact]
    public void TestLargeSpanningRecordUnconsumedBuffer() =>
        TestUnconsumedBuffer(CreateDeserializer(), new ByteArrayType().GetRandom(_random), 1);

    [Fact]
    public void TestLargeSpanningRecordUnconsumedBufferWithLeftOverBytes()
    {
        IRecordDeserializer<ISerializationTestType> deserializer = CreateDeserializer();
        TestUnconsumedBuffer(deserializer, new ByteArrayType().GetRandom(_random), 1, 42, 43, 44);

        deserializer.Clear();

        TestUnconsumedBuffer(deserializer, new ByteArrayType().GetRandom(_random), 1, 42, 43, 44);
    }

    private void TestUnconsumedBuffer(
        IRecordDeserializer<ISerializationTestType> deserializer,
        ISerializationTestType record,
        int segmentSize,
        params byte[] leftOverBytes)
    {
        var unconsumedBytes = new List<byte>();
        ReadOnlySpan<byte> serializedRecord = RecordWriter.SerializeRecord(
            new DataOutputSerializer(128), record);

        BufferAndSerializerResult result;
        while ((result = SetNextBufferForSerializer(ref serializedRecord, segmentSize)).IsFullBuffer)
        {
            IBuffer buffer = result.BuildBuffer();
            if (result.IsFullRecord)
            {
                buffer = AppendLeftOverBytes(buffer, leftOverBytes);
            }

            unconsumedBytes.AddRange(buffer.GetReadableSpan());
            deserializer.SetNextBuffer(buffer);
            AssertUnconsumedBuffer(unconsumedBytes, deserializer.GetUnconsumedBuffer());

            deserializer.GetNextRecord(DeserializationUtils.CreateInstance(record));
        }
        result.BuildBuffer().RecycleBuffer();
    }

    private static IBuffer AppendLeftOverBytes(IBuffer buffer, byte[] leftOverBytes)
    {
        using var bufferBuilder = new BufferBuilder(
            MemorySegmentFactory.AllocateUnpooledSegment(buffer.ReadableBytes + leftOverBytes.Length),
            FreeingBufferRecycler.Instance);
        using BufferConsumer bufferConsumer = bufferBuilder.CreateBufferConsumer();
        bufferBuilder.Append(buffer.GetReadableSpan());
        bufferBuilder.AppendAndCommit(leftOverBytes);
        return bufferConsumer.Build();
    }

    private static void AssertUnconsumedBuffer(List<byte> expected, IEnumerator<IBuffer> actual)
    {
        using (actual)
        {
            Assert.True(actual.MoveNext());
            Assert.True(actual.Current.GetReadableSpan().SequenceEqual(CollectionsMarshal.AsSpan(expected)));
            actual.Current.RecycleBuffer();
        }
    }

    private BufferAndSerializerResult SetNextBufferForSerializer(
        ref ReadOnlySpan<byte> serializedRecord, int segmentSize)
    {
        // create a bufferBuilder with some random starting offset to properly test handling buffer slices in
        // the deserialization code.
        int startingOffset = segmentSize > 2 ? _random.Next(segmentSize / 2) : 0;
        BufferBuilder bufferBuilder =
            BufferBuilderTestUtils.CreateFilledBufferBuilder(segmentSize + startingOffset, startingOffset);
        BufferConsumer bufferConsumer = bufferBuilder.CreateBufferConsumer();
        bufferConsumer.Build().RecycleBuffer();

        // Closing the BufferBuilder here just allow to be sure that Buffer will be recovered when
        // BufferConsumer will be closed.
        bufferBuilder.Dispose();

        serializedRecord = serializedRecord[bufferBuilder.AppendAndCommit(serializedRecord)..];
        return new BufferAndSerializerResult(
            bufferBuilder, bufferConsumer, bufferBuilder.IsFull, serializedRecord.IsEmpty);
    }

    /// <summary>A record that uses every method of <see cref="IDataInputView"/>.</summary>
    private sealed class EveryMethodRecord : IIOReadableWritable
    {
        public List<object?> Values { get; } = [];

        public byte[] Bytes { get; } = new byte[4];

        public void Write(IDataOutputView output)
        {
            output.WriteBoolean(true);
            output.WriteByte(200);
            output.WriteShort(-2);
            output.WriteShort(65_000);
            output.WriteChar('x');
            output.WriteInt(3);
            output.WriteLong(4);
            output.WriteFloat(5.5f);
            output.WriteDouble(6.5);
            output.WriteUTF("Zürich");
            output.Write("a line\r\n\n"u8.ToArray());
            output.Write([1, 2, 3, 4, 5, 6, 7, 8]);
        }

        public void Read(IDataInputView input)
        {
            Values.Add(input.ReadBoolean());
            Values.Add(input.ReadUnsignedByte());
            Values.Add(input.ReadShort());
            Values.Add(input.ReadUnsignedShort());
            Values.Add(input.ReadChar());
            Values.Add(input.ReadInt());
            Values.Add(input.ReadLong());
            Values.Add(input.ReadFloat());
            Values.Add(input.ReadDouble());
            Values.Add(input.ReadUTF());
            Values.Add(input.ReadLine());
            Values.Add(input.ReadLine());
            Values.Add(input.SkipBytes(2));
            Values.Add(input.ReadByte());
            input.SkipBytesToRead(1);
            Values.Add(input.ReadByte());
            Values.Add(input.Read(Bytes, 1, 2));
            Values.Add(input.ReadByte());
        }
    }

    /// <summary>A record that has only its bytes. The reader has to know their number.</summary>
    private sealed class BytesRecord(byte[] bytes) : IIOReadableWritable
    {
        public byte[] Bytes { get; } = bytes;

        public void Write(IDataOutputView output) => output.Write(Bytes);

        public void Read(IDataInputView input) => input.ReadFully(Bytes);
    }

    private sealed class ActionRecord(Action<IDataInputView> read) : IIOReadableWritable
    {
        public void Write(IDataOutputView output) => throw new NotSupportedException();

        public void Read(IDataInputView input) => read(input);
    }

    private sealed record BufferAndSerializerResult(
        BufferBuilder BufferBuilder, BufferConsumer BufferConsumer, bool IsFullBuffer, bool IsFullRecord)
    {
        public IBuffer BuildBuffer() => BufferBuilderTestUtils.BuildSingleBuffer(BufferConsumer);
    }
}
