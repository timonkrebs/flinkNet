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

using FlinkNet.Core.Memory;
using FlinkNet.Types;
using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Types;

/// <summary>Port of Flink's <c>StringValueSerializationTest</c>: the serialization of
/// <see cref="StringValue"/> objects.</summary>
public class StringValueSerializationTest
{
    private readonly Random _rnd = new(209348652);

    [Fact]
    public void TestNonNullValues() =>
        CheckSerialization("a", "", "bcd", "jbmbmner8 jhk hj \n \t üäßß@µ", "", "non-empty");

    [Fact]
    public void TestLongValues() =>
        CheckSerialization(LongString(), LongString(), LongString(), LongString());

    [Fact]
    public void TestMixedValues() => CheckSerialization(MixedStrings());

    [Fact]
    public void TestBinaryCopyOfLongStrings()
    {
        string[] values = MixedStrings();
        DataOutputSerializer serialized = Serialize(values);
        DataInputDeserializer source = Input(serialized);
        var target = new DataOutputSerializer(4096);
        var value = new StringValue();
        foreach (string _ in values)
        {
            value.Copy(source, target);
        }
        Assert.Equal(0, source.Available);
        Assert.True(target.WrapAsMemory().Span.SequenceEqual(serialized.WrapAsMemory().Span));
        CheckContent(values, target);
    }

    /// <summary>Unlike a nullable string, a StringValue is written without an offset in its
    /// length.</summary>
    [Theory]
    [InlineData(0, "00")]
    [InlineData(127, "7F")]
    [InlineData(128, "8001")]
    [InlineData((1 << 14) - 1, "FF7F")]
    [InlineData(1 << 14, "808001")]
    public void TestLengthEncoding(int length, string expectedPrefix)
    {
        string value = new('x', length);
        DataOutputSerializer output = Serialize(value);

        byte[] prefix = Convert.FromHexString(expectedPrefix);
        Assert.Equal(prefix.Length + length, output.Length);
        Assert.Equal(expectedPrefix, Convert.ToHexString(output.WrapAsMemory().Span[..prefix.Length]));
        CheckContent([value], output);
    }

    private string LongString() => StringUtils.GetRandomString(_rnd, 10000, 1024 * 128);

    private string[] MixedStrings() =>
        [LongString(), "", LongString(), LongString(), "", LongString(), ""];

    private static DataOutputSerializer Serialize(params string[] values)
    {
        var output = new DataOutputSerializer(4096);
        var stringValue = new StringValue();
        foreach (string value in values)
        {
            stringValue.SetValue(value);
            stringValue.Write(output);
        }
        return output;
    }

    private static DataInputDeserializer Input(DataOutputSerializer output) =>
        new(output.GetSharedBuffer(), 0, output.Length);

    private static void CheckSerialization(params string[] values) =>
        CheckContent(values, Serialize(values));

    // reads with a new and with a reused object
    private static void CheckContent(string[] values, DataOutputSerializer output)
    {
        DataInputDeserializer input = Input(output);
        DataInputDeserializer inputForReuse = Input(output);
        var reused = new StringValue();
        foreach (string expected in values)
        {
            var value = new StringValue();
            value.Read(input);
            Assert.Equal(expected, value.GetValue());
            reused.Read(inputForReuse);
            Assert.Equal(expected, reused.GetValue());
        }
        Assert.Equal(0, input.Available);
        Assert.Equal(0, inputForReuse.Available);
    }
}
