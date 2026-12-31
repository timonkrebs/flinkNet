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
using FlinkNet.Types;
using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Types;

/// <summary>Port of Flink's <c>StringSerializationTest</c>: the static string encoding of the
/// <see cref="StringValue"/> class.</summary>
public class StringSerializationTest
{
    private const int HighBit = 0x1 << 7;

    private readonly Random _rnd = new(209348652);

    [Fact]
    public void TestNonNullValues() =>
        CheckSerialization("a", "", "bcd", "jbmbmner8 jhk hj \n \t üäßß@µ", "", "non-empty");

    [Fact]
    public void TestUnicodeValues() => CheckSerialization(UnicodeStrings());

    [Fact]
    public void TestUnicodeSurrogatePairs()
    {
        string[] symbols =
        [
            "\uD800\uDF30", "\uD800\uDF31", "\uD800\uDF32", "\uD834\uDF08", "\uD834\uDF56",
            "\uD834\uDD20", "\uD802\uDC01", "\uD800\uDC09", "\uD87E\uDC9E", "\uD864\uDDF8",
            "\uD840\uDC0E", "\uD801\uDC80", "\uD801\uDC56", "\uD801\uDC05", "\uD800\uDF01",
        ];
        var buffer = new string[100];
        for (int i = 0; i < buffer.Length; i++)
        {
            var builder = new StringBuilder();
            for (int j = 0; j < 100; j++)
            {
                builder.Append(symbols[_rnd.Next(symbols.Length)]);
            }
            buffer[i] = builder.ToString();
        }
        CheckSerialization(buffer);
    }

    [Fact]
    public void TestStringBinaryCompatibility()
    {
        foreach (string testString in UnicodeStrings())
        {
            var reference = new DataOutputSerializer(64);
            ReferenceWriteString(testString, reference);
            var output = new DataOutputSerializer(64);
            StringValue.WriteString(testString, output);

            // both implementations write the same bytes and read each other's
            Assert.True(output.WrapAsMemory().Span.SequenceEqual(reference.WrapAsMemory().Span));
            Assert.Equal(testString, ReferenceReadString(Input(output)));
            Assert.Equal(testString, StringValue.ReadString(Input(reference)));
        }
    }

    [Fact]
    public void TestNullValues() =>
        CheckSerialization(
            "a", null, "", null, "bcd", null, "jbmbmner8 jhk hj \n \t üäßß@µ", null, "", null, "non-empty");

    [Fact]
    public void TestLongValues() =>
        CheckSerialization(LongString(), LongString(), LongString(), LongString());

    [Fact]
    public void TestMixedValues() => CheckSerialization(MixedStrings());

    [Fact]
    public void TestBinaryCopyOfLongStrings()
    {
        string?[] values = MixedStrings();
        DataInputDeserializer source = Input(Serialize(values));
        var target = new DataOutputSerializer(4096);
        foreach (string? _ in values)
        {
            StringValue.CopyString(source, target);
        }
        Assert.Equal(0, source.Available);
        CheckContent(values, target);
    }

    /// <summary>The length is written with an offset of one and in as few bytes as
    /// possible.</summary>
    [Theory]
    [InlineData(null, "00")]
    [InlineData(0, "01")]
    [InlineData(126, "7F")]
    [InlineData(127, "8001")]
    [InlineData((1 << 14) - 2, "FF7F")]
    [InlineData((1 << 14) - 1, "808001")]
    [InlineData((1 << 21) - 2, "FFFF7F")]
    [InlineData((1 << 21) - 1, "80808001")]
    public void TestLengthEncoding(int? length, string expectedPrefix)
    {
        string? value = length is int n ? new string('x', n) : null;
        DataOutputSerializer output = Serialize(value);

        byte[] prefix = Convert.FromHexString(expectedPrefix);
        Assert.Equal(prefix.Length + (length ?? 0), output.Length);
        Assert.Equal(expectedPrefix, Convert.ToHexString(output.WrapAsMemory().Span[..prefix.Length]));
        Assert.Equal(value, StringValue.ReadString(Input(output)));

        var copy = new DataOutputSerializer(64);
        StringValue.CopyString(Input(output), copy);
        Assert.True(copy.WrapAsMemory().Span.SequenceEqual(output.WrapAsMemory().Span));
    }

    /// <summary>A char takes one byte below 2^7, two below 2^14, else three.</summary>
    [Theory]
    [InlineData('\0', "00")]
    [InlineData('\u007f', "7F")]
    [InlineData('\u0080', "8001")]
    [InlineData('\u3fff', "FF7F")]
    [InlineData('\u4000', "808001")]
    [InlineData('\uffff', "FFFF03")]
    public void TestCharEncoding(char value, string expected)
    {
        DataOutputSerializer output = Serialize(value.ToString());
        Assert.Equal("02" + expected, Convert.ToHexString(output.WrapAsMemory().Span));
        Assert.Equal(value.ToString(), StringValue.ReadString(Input(output)));
    }

    /// <summary>The bytes do not depend on the size of the blocks in which strings are read and
    /// written, wherever a character ends.</summary>
    [Fact]
    public void TestBlocks()
    {
        int[] blocks = [681, 1362, 2048, 4096];
        int[] lengths = [0, 1, 7, .. blocks.SelectMany(n => Enumerable.Range(n - 3, 7))];
        foreach (int length in lengths)
        {
            foreach (int percentOfOtherCharacters in new[] { 0, 1, 50, 100 })
            {
                var chars = new char[length];
                for (int i = 0; i < length; i++)
                {
                    chars[i] = _rnd.Next(100) >= percentOfOtherCharacters
                        ? (char)_rnd.Next(128)
                        : (char)_rnd.Next(128, _rnd.Next(2) == 0 ? 1 << 14 : 1 << 16);
                }

                string value = new(chars);
                byte[] expected = [.. Encode(length + 1), .. chars.SelectMany(c => Encode(c))];
                DataOutputSerializer output = Serialize(value, "next");
                Assert.Equal(expected, output.GetCopyOfBuffer()[..expected.Length]);
                DataInputDeserializer input = Input(output);
                Assert.Equal(value, StringValue.ReadString(input));
                Assert.Equal(expected.Length, input.Position);
                Assert.Equal("next", StringValue.ReadString(input));

                var stream = new MemoryStream(expected);
                Assert.Equal(value, StringValue.ReadString(new DataInputViewStreamWrapper(stream)));
                Assert.Equal(expected.Length, stream.Position);
                if (length > 0)
                {
                    Assert.Throws<EndOfStreamException>(() => StringValue.ReadString(
                        new DataInputDeserializer(expected, 0, expected.Length - 1)));
                }
            }
        }

        static IEnumerable<byte> Encode(int number)
        {
            for (; number >= 128; number >>= 7)
            {
                yield return (byte)(number | 128);
            }

            yield return (byte)number;
        }
    }

    // --------------------------------------------------------------------------------------------

    private string LongString() => StringUtils.GetRandomString(_rnd, 10000, 1024 * 128);

    private string LongString(int minValue, int maxValue) =>
        StringUtils.GetRandomString(_rnd, 10000, 1024 * 128, (char)minValue, (char)maxValue);

    private string[] UnicodeStrings() =>
    [
        LongString(1, 127),
        LongString(128, 16383),
        LongString(16384, 65535),
        LongString(1, 16383),
        LongString(1, 65535),
        LongString(128, 65535),
    ];

    private string?[] MixedStrings() =>
        [LongString(), "", LongString(), null, LongString(), null, "", LongString(), "", null];

    private static DataOutputSerializer Serialize(params string?[] values)
    {
        var output = new DataOutputSerializer(4096);
        foreach (string? value in values)
        {
            StringValue.WriteString(value, output);
        }
        return output;
    }

    private static DataInputDeserializer Input(DataOutputSerializer output) =>
        new(output.GetSharedBuffer(), 0, output.Length);

    private static void CheckSerialization(params string?[] values) =>
        CheckContent(values, Serialize(values));

    private static void CheckContent(string?[] values, DataOutputSerializer output)
    {
        DataInputDeserializer input = Input(output);
        foreach (string? value in values)
        {
            Assert.Equal(value, StringValue.ReadString(input));
        }
        Assert.Equal(0, input.Available);
    }

    // The straightforward implementation of the format, called the old one in Java's test. It
    // checks the bytes independently of the implementation under test.

    private static string? ReferenceReadString(IDataInputView input)
    {
        int len = ReadVarInt(input) - 1;
        if (len < 0)
        {
            return null;
        }
        var builder = new StringBuilder();
        for (int i = 0; i < len; i++)
        {
            builder.Append((char)ReadVarInt(input));
        }
        return builder.ToString();

        static int ReadVarInt(IDataInputView input)
        {
            int value = 0;
            int shift = 0;
            int curr;
            while ((curr = input.ReadUnsignedByte()) >= HighBit)
            {
                value |= (curr & 0x7f) << shift;
                shift += 7;
            }
            return value | curr << shift;
        }
    }

    private static void ReferenceWriteString(string? value, IDataOutputView output)
    {
        WriteVarInt(value == null ? 0 : value.Length + 1, output);
        foreach (char c in value ?? "")
        {
            WriteVarInt(c, output);
        }

        static void WriteVarInt(int value, IDataOutputView output)
        {
            while (value >= HighBit)
            {
                output.Write(value | HighBit);
                value >>>= 7;
            }
            output.Write(value);
        }
    }
}
