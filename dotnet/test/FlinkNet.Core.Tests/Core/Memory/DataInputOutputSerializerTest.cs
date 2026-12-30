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
using FlinkNet.Tests.TestUtils.Serialization.Types;
using Xunit;

namespace FlinkNet.Tests.Core.Memory;

/// <summary>Tests for the combination of <see cref="DataOutputSerializer"/> and
/// <see cref="DataInputDeserializer"/>.</summary>
public class DataInputOutputSerializerTest
{
    private readonly Random _random = new(42);

    /// <summary>Java's test of <c>wrapAsByteBuffer</c>, which <see cref="DataOutputSerializer.WrapAsMemory"/>
    /// replaces.</summary>
    [Fact]
    public void TestWrapAsMemory()
    {
        ISerializationTestType randomInt = new IntType().GetRandom(_random);

        var serializer = new DataOutputSerializer(randomInt.Length);
        MemorySegment segment = MemorySegmentFactory.AllocateUnpooledSegment(randomInt.Length);

        // empty buffer, read buffer should be empty
        ReadOnlyMemory<byte> wrapper = serializer.WrapAsMemory();
        Assert.True(wrapper.IsEmpty);

        // write to data output, read buffer should still be empty
        randomInt.Write(serializer);
        Assert.True(wrapper.IsEmpty);

        // get updated read buffer, read buffer should contain written data
        wrapper = serializer.WrapAsMemory();
        Assert.Equal(randomInt.Length, wrapper.Length);

        // clear data output, read buffer should still contain written data
        serializer.Clear();
        Assert.Equal(randomInt.Length, wrapper.Length);

        // get updated read buffer, should be empty
        wrapper = serializer.WrapAsMemory();
        Assert.True(wrapper.IsEmpty);

        // write to data output and read back to memory
        randomInt.Write(serializer);
        wrapper = serializer.WrapAsMemory();
        wrapper.Span.CopyTo(segment.AsSpan(0, randomInt.Length));

        var actual = new IntType();
        actual.Read(new DataInputDeserializer(segment.GetArray()));
        Assert.Equal(randomInt, actual);
    }

    [Fact]
    public void TestRandomValuesWriteRead()
    {
        const int numElements = 100000;
        ISerializationTestType[] reference = [.. ISerializationTestType.RandomRecords(numElements, _random)];

        var serializer = new DataOutputSerializer(1);
        foreach (ISerializationTestType value in reference)
        {
            int start = serializer.Length;
            value.Write(serializer);
            Assert.Equal(value.Length, serializer.Length - start);
        }

        var deserializer = new DataInputDeserializer(serializer.GetSharedBuffer(), 0, serializer.Length);
        foreach (ISerializationTestType expected in reference)
        {
            var actual = (ISerializationTestType)Activator.CreateInstance(expected.GetType())!;
            actual.Read(deserializer);
            Assert.Equal(expected, actual);
        }
        Assert.Equal(0, deserializer.Available);
    }

    [Fact]
    public void TestLongUTFWriteRead()
    {
        string expected = RandomString();

        var serializer = new DataOutputSerializer(1);
        serializer.WriteLongUTF(expected);
        var deserializer = new DataInputDeserializer(serializer.GetSharedBuffer());

        Assert.Equal(expected, deserializer.ReadLongUTF());
    }

    [Fact]
    public void TestUTFWriteRead()
    {
        string expected = RandomString();

        var serializer = new DataOutputSerializer(1);
        serializer.WriteUTF(expected);
        var deserializer = new DataInputDeserializer(serializer.GetSharedBuffer());

        Assert.Equal(expected, deserializer.ReadUTF());
    }

    /// <summary>Not in Java: every char can be read, also one that isn't a valid text on its own.</summary>
    [Fact]
    public void TestUTFOfAllChars()
    {
        IEnumerable<char> allChars = Enumerable.Range(0, 65536).Select(c => (char)c);
        string[] texts = [.. allChars.Chunk(1000).Select(chars => new string(chars))];
        var serializer = new DataOutputSerializer(1);
        foreach (string text in texts)
        {
            serializer.WriteUTF(text);
        }

        var deserializer = new DataInputDeserializer(serializer.GetCopyOfBuffer());
        using var stream = new DataInputViewStreamWrapper(new MemoryStream(serializer.GetCopyOfBuffer()));
        Assert.All(texts, text => Assert.Equal(text, deserializer.ReadUTF(), StringComparer.Ordinal));
        Assert.All(texts, text => Assert.Equal(text, stream.ReadUTF(), StringComparer.Ordinal));
        Assert.Equal(0, deserializer.Available);
    }

    /// <summary>Not in Java: the errors are those of Java's <c>DataInputDeserializer</c>.</summary>
    [Theory]
    [InlineData(new byte[] { 0xC3 }, "malformed input: partial character at end")]
    [InlineData(new byte[] { 0x61, 0xC3 }, "malformed input: partial character at end")]
    [InlineData(new byte[] { 0xE2, 0x82 }, "malformed input: partial character at end")]
    [InlineData(new byte[] { 0x61, 0xC3, 0x28 }, "malformed input around byte 3")]
    [InlineData(new byte[] { 0xC3, 0xC3 }, "malformed input around byte 2")]
    [InlineData(new byte[] { 0xE2, 0x28, 0xA1 }, "malformed input around byte 2")]
    [InlineData(new byte[] { 0xE2, 0x82, 0x28 }, "malformed input around byte 2")]
    [InlineData(new byte[] { 0x80 }, "malformed input around byte 0")]
    [InlineData(new byte[] { 0x61, 0xF0, 0x9F, 0x98, 0x80 }, "malformed input around byte 1")]
    public void TestMalformedUTF(byte[] bytes, string expectedMessage)
    {
        byte[] record = [0, (byte)bytes.Length, .. bytes, 42];
        var deserializer = new DataInputDeserializer(record);
        using var stream = new DataInputViewStreamWrapper(new MemoryStream(record));

        Assert.Equal(expectedMessage, Assert.Throws<IOException>(deserializer.ReadUTF).Message);
        Assert.Equal(expectedMessage, Assert.Throws<IOException>(stream.ReadUTF).Message);

        // the next value can still be read
        Assert.Equal(42, deserializer.ReadByte());
        Assert.Equal(42, stream.ReadByte());
    }

    /// <summary>The length of a text takes two bytes in this format.</summary>
    [Fact]
    public void TestLongestUTF()
    {
        string longest = new('a', ushort.MaxValue);
        var serializer = new DataOutputSerializer(1);
        serializer.WriteUTF(longest);

        Assert.Equal(longest, new DataInputDeserializer(serializer.GetSharedBuffer()).ReadUTF());
        Assert.Throws<IOException>(() => serializer.WriteUTF(longest + "a"));
        Assert.Equal(longest.Length + 2, serializer.Length);
    }

    [Fact]
    public void TestSkipBytesToWrite()
    {
        var serializer = new DataOutputSerializer(4);
        serializer.WriteByte(1);

        serializer.SkipBytesToWrite(3);
        Assert.Equal<byte[]>([1, 0, 0, 0], serializer.GetCopyOfBuffer());
        Assert.Throws<EndOfStreamException>(() => serializer.SkipBytesToWrite(1));
        Assert.Equal(4, serializer.Length);
    }

    [Fact]
    public void TestInvalidStartSize() =>
        Assert.Throws<ArgumentException>(() => new DataOutputSerializer(0));

    [Theory]
    [InlineData(-1, 2)]
    [InlineData(0, -1)]
    [InlineData(2, 3)]
    public void TestWriteChecksBounds(int off, int len)
    {
        var serializer = new DataOutputSerializer(1);
        MemorySegment segment = MemorySegmentFactory.Wrap(new byte[4]);

        Assert.Throws<IndexOutOfRangeException>(() => serializer.Write(new byte[4], off, len));
        Assert.Throws<IndexOutOfRangeException>(() => serializer.Write(segment, off, len));
        Assert.Equal(0, serializer.Length);
    }

    /// <summary>Decodes random bytes. Most of them are invalid and result in a replacement
    /// character.</summary>
    private string RandomString()
    {
        var bytes = new byte[1000];
        _random.NextBytes(bytes);
        return Encoding.UTF8.GetString(bytes);
    }
}
