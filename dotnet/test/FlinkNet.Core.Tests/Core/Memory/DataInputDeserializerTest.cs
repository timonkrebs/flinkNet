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
using Xunit;

namespace FlinkNet.Tests.Core.Memory;

/// <summary>Test suite for the <see cref="DataInputDeserializer"/> class.</summary>
public class DataInputDeserializerTest
{
    [Fact]
    public void TestAvailable()
    {
        byte[] bytes = [];
        var dis = new DataInputDeserializer(bytes, 0, bytes.Length);
        Assert.Equal(bytes.Length, dis.Available);

        bytes = [1, 2, 3];
        dis = new DataInputDeserializer(bytes, 0, bytes.Length);
        Assert.Equal(bytes.Length, dis.Available);

        dis.ReadByte();
        Assert.Equal(2, dis.Available);
        dis.ReadByte();
        Assert.Equal(1, dis.Available);
        dis.ReadByte();
        Assert.Equal(0, dis.Available);

        Assert.Throws<EndOfStreamException>(() => dis.ReadByte());
        Assert.Equal(0, dis.Available);
    }

    [Fact]
    public void TestReadWithLenZero()
    {
        byte[] bytes = [];
        var dis = new DataInputDeserializer(bytes, 0, bytes.Length);
        Assert.Equal(0, dis.Available);

        byte[] bytesForRead = [];
        Assert.Equal(0, dis.Read(bytesForRead, 0, 0)); // do not throw when read with len 0
    }

    /// <summary>PORT NOTE: Java's readLine drops the final character of an unterminated
    /// last line; the port keeps it (see DataInputDeserializer.ReadLine).</summary>
    [Fact]
    public void TestReadLine()
    {
        byte[] bytes = "first\r\nsecond\nlast"u8.ToArray();
        var dis = new DataInputDeserializer(bytes, 0, bytes.Length);

        Assert.Equal("first", dis.ReadLine());
        Assert.Equal("second", dis.ReadLine());
        Assert.Equal("last", dis.ReadLine());
        Assert.Null(dis.ReadLine());
    }

    [Fact]
    public void TestReadRemainingBytes()
    {
        var dis = new DataInputDeserializer([1, 2, 3, 4, 5], 1, 3);
        byte[] target = new byte[4];

        Assert.Equal(2, dis.Read(target, 1, 2));
        Assert.Equal<byte[]>([0, 2, 3, 0], target);
        Assert.Equal(1, dis.Read(target));
        Assert.Equal<byte[]>([4, 2, 3, 0], target);
        Assert.Equal(-1, dis.Read(target));
        Assert.Equal(4, dis.Position);
    }

    [Fact]
    public void TestSkipRemainingBytes()
    {
        var dis = new DataInputDeserializer([1, 2, 3, 4, 5], 1, 3);

        Assert.Equal(2, dis.SkipBytes(2));
        Assert.Equal(1, dis.SkipBytes(2));
        Assert.Equal(0, dis.SkipBytes(1));
        Assert.Equal(4, dis.Position);
        Assert.Throws<EndOfStreamException>(() => dis.SkipBytesToRead(1));
    }

    [Theory]
    [InlineData(-1, 1)]
    [InlineData(0, -1)]
    [InlineData(3, 3)]
    [InlineData(0, 6)]
    public void TestInvalidBuffer(int start, int len) =>
        Assert.Throws<ArgumentException>(() => new DataInputDeserializer(new byte[5], start, len));

    /// <summary>Like Java, a destination range too small for the requested length is rejected
    /// even when fewer bytes remain to be read.</summary>
    [Theory]
    [InlineData(0, 100)]
    [InlineData(4, 2)]
    [InlineData(-1, 2)]
    public void TestReadRejectsInvalidDestination(int off, int len)
    {
        byte[] source = [1];
        var dis = new DataInputDeserializer(source, 0, source.Length);
        Assert.Throws<IndexOutOfRangeException>(() => dis.Read(new byte[5], off, len));
        Assert.Throws<IndexOutOfRangeException>(() => dis.ReadFully(new byte[5], off, len));
        Assert.Equal(1, dis.Available);
    }

    [Fact]
    public void TestReadRejectsNegativeLength()
    {
        var dis = new DataInputDeserializer([1]);
        Assert.Throws<IndexOutOfRangeException>(() => dis.Read(new byte[5], 0, -1));
        Assert.Throws<ArgumentException>(() => dis.ReadFully(new byte[5], 0, -1));
    }
}
