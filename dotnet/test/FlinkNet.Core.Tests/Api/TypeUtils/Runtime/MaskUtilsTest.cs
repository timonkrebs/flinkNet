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

using FlinkNet.Api.TypeUtils.Runtime;
using FlinkNet.Core.Memory;
using Xunit;

namespace FlinkNet.Tests.Api.TypeUtils.Runtime;

/// <summary>Tests for <see cref="MaskUtils"/>. Java has none.</summary>
public class MaskUtilsTest
{
    [Fact]
    public void TestBits()
    {
        Assert.Equal([], Write([]));
        Assert.Equal([0b_1000_0000], Write([true]));
        Assert.Equal([0b_0100_0000], Write([false, true, false]));
        Assert.Equal([0b_1000_0001], Write([true, false, false, false, false, false, false, true]));
        Assert.Equal(
            [0b_0000_0001, 0b_1000_0000],
            Write([false, false, false, false, false, false, false, true, true]));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(7)]
    [InlineData(8)]
    [InlineData(9)]
    [InlineData(16)]
    [InlineData(300)]
    public void TestRoundTrip(int length)
    {
        bool[] mask = Enumerable.Range(0, length).Select(i => i % 3 == 0 || i % 7 == 0).ToArray();
        byte[] data = Write(mask);
        Assert.Equal((length + 7) / 8, data.Length);

        var input = new DataInputDeserializer(data);
        bool[] read = Enumerable.Repeat(true, length).ToArray();
        MaskUtils.ReadIntoMask(input, read);
        Assert.Equal(mask, read);
        Assert.Equal(0, input.Available);

        input = new DataInputDeserializer(data);
        var output = new DataOutputSerializer(1);
        read = Enumerable.Repeat(true, length).ToArray();
        MaskUtils.ReadIntoAndCopyMask(input, output, read);
        Assert.Equal(mask, read);
        Assert.Equal(data, output.GetCopyOfBuffer());
    }

    [Fact]
    public void TestEndOfInput() =>
        Assert.Throws<EndOfStreamException>(
            () => MaskUtils.ReadIntoMask(new DataInputDeserializer([1]), new bool[9]));

    private static byte[] Write(bool[] mask)
    {
        var output = new DataOutputSerializer(1);
        MaskUtils.WriteMask(mask, output);
        return output.GetCopyOfBuffer();
    }
}
