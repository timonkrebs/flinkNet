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

using System.Text;
using FlinkNet.Core.Memory;
using Xunit;

namespace FlinkNet.Tests.Core.Memory;

/// <summary>
/// Round-trip tests for <see cref="DataOutputSerializer"/>, <see cref="DataInputDeserializer"/>
/// and the stream wrappers, pinning the Java DataOutput big-endian wire format. Java's own tests are in
/// <see cref="DataInputOutputSerializerTest"/>.
/// </summary>
public class DataInputOutputSerializationTest
{
    [Fact]
    public void TestWireFormatIsBigEndian()
    {
        var output = new DataOutputSerializer(16);
        output.WriteInt(0x01020304);
        output.WriteShort(0x0506);
        output.WriteLong(0x0708090A0B0C0D0EL);
        output.WriteChar('ሴ');

        Assert.Equal(
            new byte[]
            {
                0x01, 0x02, 0x03, 0x04,
                0x05, 0x06,
                0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E,
                0x12, 0x34,
            },
            output.GetCopyOfBuffer());
    }

    [Fact]
    public void TestPrimitiveRoundTrip()
    {
        var rnd = new Random(42);
        var output = new DataOutputSerializer(1);

        var bools = new bool[100];
        var bytes = new byte[100];
        var shorts = new short[100];
        var chars = new char[100];
        var ints = new int[100];
        var longs = new long[100];
        var floats = new float[100];
        var doubles = new double[100];

        for (int i = 0; i < 100; i++)
        {
            bools[i] = rnd.Next(2) == 0;
            bytes[i] = (byte)rnd.Next(256);
            shorts[i] = (short)rnd.Next(short.MinValue, short.MaxValue + 1);
            chars[i] = (char)rnd.Next(char.MaxValue + 1);
            ints[i] = rnd.Next(int.MinValue, int.MaxValue);
            longs[i] = rnd.NextInt64(long.MinValue, long.MaxValue);
            floats[i] = (float)rnd.NextDouble();
            doubles[i] = rnd.NextDouble();

            output.WriteBoolean(bools[i]);
            output.WriteByte(bytes[i]);
            output.WriteShort(shorts[i]);
            output.WriteChar(chars[i]);
            output.WriteInt(ints[i]);
            output.WriteLong(longs[i]);
            output.WriteFloat(floats[i]);
            output.WriteDouble(doubles[i]);
        }

        var input = new DataInputDeserializer(output.GetSharedBuffer(), 0, output.Length);
        for (int i = 0; i < 100; i++)
        {
            Assert.Equal(bools[i], input.ReadBoolean());
            Assert.Equal(bytes[i], input.ReadByte());
            Assert.Equal(shorts[i], input.ReadShort());
            Assert.Equal(chars[i], input.ReadChar());
            Assert.Equal(ints[i], input.ReadInt());
            Assert.Equal(longs[i], input.ReadLong());
            Assert.Equal(floats[i], input.ReadFloat());
            Assert.Equal(doubles[i], input.ReadDouble());
        }
        Assert.Equal(0, input.Available);
    }

    [Fact]
    public void TestUtfRoundTrip()
    {
        string[] strings =
        [
            "",
            "abc",
            "Flink",
            "äöü ßẞ",                 // 2-byte sequences
            "߿ࠀ￿", // boundary code points incl. 3-byte
            "中文字符串",               // 3-byte sequences
            "mixed ascii und 中文 plus äöü",
        ];

        var output = new DataOutputSerializer(4);
        foreach (string s in strings)
        {
            output.WriteUTF(s);
            output.WriteLongUTF(s);
        }

        var input = new DataInputDeserializer(output.GetCopyOfBuffer());
        foreach (string s in strings)
        {
            Assert.Equal(s, input.ReadUTF());
            Assert.Equal(s, input.ReadLongUTF());
        }
        Assert.Equal(0, input.Available);
    }

    [Fact]
    public void TestUtfUsesJavaModifiedUtf8Lengths()
    {
        // U+0000 encodes as the two-byte sequence 0xC0 0x80 in modified UTF-8
        var output = new DataOutputSerializer(8);
        output.WriteUTF("\0");
        Assert.Equal(new byte[] { 0x00, 0x02, 0xC0, 0x80 }, output.GetCopyOfBuffer());

        var input = new DataInputDeserializer(output.GetCopyOfBuffer());
        Assert.Equal("\0", input.ReadUTF());
    }

    [Fact]
    public void TestBufferGrowsAndSetPosition()
    {
        var output = new DataOutputSerializer(1);
        for (int i = 0; i < 1000; i++)
        {
            output.WriteLong(i);
        }
        Assert.Equal(8000, output.Length);

        output.WriteIntUnsafe(0x7F7F7F7F, 0);
        var input = new DataInputDeserializer(output.GetSharedBuffer(), 0, output.Length);
        Assert.Equal(0x7F7F7F7F, input.ReadInt());

        output.SetPosition(8);
        Assert.Equal(8, output.Length);
        Assert.Throws<ArgumentException>(() => output.SetPosition(9));

        output.Clear();
        Assert.Equal(0, output.Length);
    }

    [Fact]
    public void TestCopyBetweenViews()
    {
        var source = new DataOutputSerializer(16);
        source.WriteLong(0x1122334455667788L);
        source.WriteInt(0x4CD55DE6);

        var target = new DataOutputSerializer(16);
        target.SkipBytesToWrite(4);
        target.Write(new DataInputDeserializer(source.GetCopyOfBuffer()), 12);

        var input = new DataInputDeserializer(target.GetCopyOfBuffer());
        input.SkipBytesToRead(4);
        Assert.Equal(0x1122334455667788L, input.ReadLong());
        Assert.Equal(0x4CD55DE6, input.ReadInt());
    }

    /// <summary>Copying from another view lets the buffer grow, like all other methods. Java
    /// fails.</summary>
    [Fact]
    public void TestCopyFromViewGrowsBuffer()
    {
        byte[] data = [.. Enumerable.Range(0, 100).Select(i => (byte)i)];
        var source = new DataInputDeserializer(data);
        var target = new DataOutputSerializer(3);

        target.Write(source, 1);
        target.Write(source, 0);
        target.Write(source, 2);
        target.Write(source, 97);

        Assert.Equal(data, target.GetCopyOfBuffer());
        Assert.Equal(0, source.Available);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void TestWriteMemorySegment(bool offHeap)
    {
        MemorySegment segment = offHeap
            ? MemorySegmentFactory.AllocateUnpooledOffHeapMemory(8)
            : MemorySegmentFactory.AllocateUnpooledSegment(8);
        segment.PutLongBigEndian(0, 0x0102030405060708L);

        var output = new DataOutputSerializer(1);
        output.Write(segment, 2, 4);
        output.Write(segment, 0, 8);
        Assert.Equal<byte[]>([3, 4, 5, 6, 1, 2, 3, 4, 5, 6, 7, 8], output.GetCopyOfBuffer());
        Assert.Throws<IndexOutOfRangeException>(() => output.Write(segment, 6, 3));

        segment.Free();
        Assert.Throws<InvalidOperationException>(() => output.Write(segment, 2, 4));
        Assert.Equal(12, output.Length);
    }

    [Fact]
    public void TestStreamWrappersRoundTrip()
    {
        var stream = new MemoryStream();
        var output = new DataOutputViewStreamWrapper(stream);
        output.WriteBoolean(true);
        output.WriteByte(0xFE);
        output.WriteShort(-12345);
        output.WriteChar('λ');
        output.WriteInt(int.MinValue);
        output.WriteLong(long.MaxValue);
        output.WriteFloat(3.14f);
        output.WriteDouble(Math.E);
        output.WriteUTF("Flink auf .NET — 流处理");

        // the stream wrapper and the byte-array serializer must produce identical bytes
        var serializer = new DataOutputSerializer(64);
        serializer.WriteBoolean(true);
        serializer.WriteByte(0xFE);
        serializer.WriteShort(-12345);
        serializer.WriteChar('λ');
        serializer.WriteInt(int.MinValue);
        serializer.WriteLong(long.MaxValue);
        serializer.WriteFloat(3.14f);
        serializer.WriteDouble(Math.E);
        serializer.WriteUTF("Flink auf .NET — 流处理");
        Assert.Equal(serializer.GetCopyOfBuffer(), stream.ToArray());

        stream.Position = 0;
        var input = new DataInputViewStreamWrapper(stream);
        Assert.True(input.ReadBoolean());
        Assert.Equal(0xFE, input.ReadUnsignedByte());
        Assert.Equal(-12345, input.ReadShort());
        Assert.Equal('λ', input.ReadChar());
        Assert.Equal(int.MinValue, input.ReadInt());
        Assert.Equal(long.MaxValue, input.ReadLong());
        Assert.Equal(3.14f, input.ReadFloat());
        Assert.Equal(Math.E, input.ReadDouble());
        Assert.Equal("Flink auf .NET — 流处理", input.ReadUTF());
    }

    /// <summary>Java's DataOutput writes canonical NaN bits (verified on a JDK: 7fc00000 and
    /// 7ff8000000000000), whatever the NaN's payload or sign.</summary>
    [Fact]
    public void TestNaNIsWrittenCanonically()
    {
        float payloadFloatNaN = BitConverter.Int32BitsToSingle(0x7fc00001);
        double negativeNaN = BitConverter.Int64BitsToDouble(unchecked((long)0xfff8000000000000L));

        foreach (Func<Stream?, IDataOutputView> create in new Func<Stream?, IDataOutputView>[]
        {
            _ => new DataOutputSerializer(32),
            stream => new DataOutputViewStreamWrapper(stream!),
        })
        {
            var stream = new MemoryStream();
            IDataOutputView output = create(stream);
            output.WriteFloat(float.NaN);
            output.WriteFloat(payloadFloatNaN);
            output.WriteDouble(double.NaN);
            output.WriteDouble(negativeNaN);

            byte[] bytes = output is DataOutputSerializer serializer
                ? serializer.GetCopyOfBuffer()
                : stream.ToArray();
            Assert.Equal<byte[]>(
                [
                    0x7f, 0xc0, 0x00, 0x00,
                    0x7f, 0xc0, 0x00, 0x00,
                    0x7f, 0xf8, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
                    0x7f, 0xf8, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
                ],
                bytes);
        }
    }

    /// <summary>Like closing Java's DataInputStream/DataOutputStream, disposing a wrapper
    /// disposes its stream (the output wrapper flushes first), unless created with leaveOpen.</summary>
    [Fact]
    public void TestStreamWrappersDisposeTheirStreams()
    {
        var inStream = new MemoryStream(new byte[4]);
        using (new DataInputViewStreamWrapper(inStream))
        {
        }
        Assert.False(inStream.CanRead);

        var keptIn = new MemoryStream(new byte[4]);
        using (new DataInputViewStreamWrapper(keptIn, leaveOpen: true))
        {
        }
        Assert.True(keptIn.CanRead);

        var outStream = new MemoryStream();
        using (new DataOutputViewStreamWrapper(outStream))
        {
        }
        Assert.False(outStream.CanWrite);

        var target = new MemoryStream();
        var buffered = new BufferedStream(target, 1024);
        using (var output = new DataOutputViewStreamWrapper(buffered, leaveOpen: true))
        {
            output.WriteInt(42);
        }
        Assert.True(buffered.CanWrite);
        Assert.Equal<byte[]>([0, 0, 0, 42], target.ToArray());
    }

    /// <summary>
    /// Like Java's <c>DataInputStream.readLine</c>, the input wrapper ends a line at LF, CR or
    /// CRLF, and the byte after a lone CR stays available to the next read of any kind
    /// (outcomes verified on a JDK). <see cref="DataInputDeserializer"/> keeps Flink's own
    /// LF-only variant.
    /// </summary>
    [Fact]
    public void TestStreamWrapperReadLineTerminators()
    {
        var lines = WrapLatin1("a\rb\nc\r\nd\r");
        Assert.Equal("a", lines.ReadLine());
        Assert.Equal("b", lines.ReadLine());
        Assert.Equal("c", lines.ReadLine());
        Assert.Equal("d", lines.ReadLine());
        Assert.Null(lines.ReadLine());

        var mixed = WrapLatin1("a\rXY\r\r\n");
        Assert.Equal("a", mixed.ReadLine());
        Assert.Equal((byte)'X', mixed.ReadByte());
        Assert.Equal("Y", mixed.ReadLine());
        Assert.Equal(string.Empty, mixed.ReadLine());
        Assert.Null(mixed.ReadLine());

        var fully = WrapLatin1("a\rXYZW");
        Assert.Equal("a", fully.ReadLine());
        byte[] three = new byte[3];
        fully.ReadFully(three);
        Assert.Equal("XYZ", Encoding.Latin1.GetString(three));
        Assert.Equal('W', fully.ReadUnsignedByte());

        var unsigned = WrapLatin1("\rÿ");
        Assert.Equal(string.Empty, unsigned.ReadLine());
        Assert.Equal(255, unsigned.ReadUnsignedByte());
        Assert.Equal(-1, unsigned.Read(new byte[1]));

        var skip = WrapLatin1("a\rbc");
        Assert.Equal("a", skip.ReadLine());
        Assert.Equal(2, skip.SkipBytes(5));
        Assert.Equal(-1, skip.Read(new byte[1]));

        var read = WrapLatin1("a\rbc");
        Assert.Equal("a", read.ReadLine());
        byte[] five = new byte[5];
        Assert.Equal(2, read.Read(five, 0, 5));
        Assert.Equal((byte)'b', five[0]);
        Assert.Equal((byte)'c', five[1]);

        var number = WrapLatin1("a\r\0\0\0\u0007");
        Assert.Equal("a", number.ReadLine());
        Assert.Equal(7, number.ReadInt());
    }

    private static DataInputViewStreamWrapper WrapLatin1(string text) =>
        new(new MemoryStream(Encoding.Latin1.GetBytes(text)));
}
