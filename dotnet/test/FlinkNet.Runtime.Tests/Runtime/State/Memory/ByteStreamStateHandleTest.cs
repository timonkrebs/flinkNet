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

using FlinkNet.Core.Fs;
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.State.Memory;
using Xunit;

namespace FlinkNet.Tests.Runtime.State.Memory;

/// <summary>Tests for the <see cref="ByteStreamStateHandle"/>.</summary>
public class ByteStreamStateHandleTest
{
    [Fact]
    public void TestStreamSeekAndPos()
    {
        byte[] data = [34, 25, 22, 66, 88, 54];
        var handle = new ByteStreamStateHandle("name", data);

        // read backwards, one byte at a time
        for (int i = data.Length; i >= 0; i--)
        {
            using FSDataInputStream input = handle.OpenInputStream();
            input.Seek(i);
            Assert.Equal(i, input.GetPos());
            Assert.Equal(i < data.Length ? data[i] : -1, input.ReadByte());
            Assert.Equal(Math.Min(i + 1, data.Length), input.GetPos());
        }

        // reading past the end makes no difference
        using FSDataInputStream atEnd = handle.OpenInputStream();
        atEnd.Seek(data.Length);
        for (int i = 0; i < 3; i++)
        {
            Assert.Equal(-1, atEnd.ReadByte());
        }

        Assert.Equal(data.Length, atEnd.GetPos());
    }

    [Theory]
    [InlineData(-2L)]
    [InlineData(11L)]
    [InlineData(int.MaxValue + 100L)]
    public void TestStreamSeekOutOfBounds(long position)
    {
        using FSDataInputStream input = new ByteStreamStateHandle("name", new byte[10]).OpenInputStream();
        Assert.Throws<IOException>(() => input.Seek(position));
    }

    [Fact]
    public void TestBulkRead()
    {
        byte[] data = [34, 25, 22, 66];
        var handle = new ByteStreamStateHandle("name", data);
        const int TargetLength = 8;

        for (int start = 0; start < data.Length; start++)
        {
            for (int count = 0; count < TargetLength; count++)
            {
                using FSDataInputStream input = handle.OpenInputStream();
                input.Seek(start);

                var target = new byte[TargetLength];
                int read = input.Read(target, TargetLength - count, count);

                // PORT NOTE: at the end of a stream, .NET returns 0 instead of -1
                Assert.Equal(Math.Min(count, data.Length - start), read);
                Assert.Equal(
                    data[start..(start + read)],
                    target[(TargetLength - count)..(TargetLength - count + read)]);
                Assert.Equal(start + read, input.GetPos());
                Assert.Equal(start + read < data.Length ? data[start + read] : -1, input.ReadByte());
            }
        }
    }

    [Theory]
    [InlineData(-1, 5)]
    [InlineData(10, 5)]
    [InlineData(0, -2)]
    [InlineData(5, 6)]
    [InlineData(5, int.MaxValue)]
    public void TestBulkReadIndexOutOfBounds(int offset, int count)
    {
        using FSDataInputStream input = new ByteStreamStateHandle("name", new byte[10]).OpenInputStream();
        Assert.Throws<ArgumentOutOfRangeException>(() => input.Read(new byte[10], offset, count));
    }

    [Fact]
    public void TestStreamWithEmptyByteArray()
    {
        using FSDataInputStream input = new ByteStreamStateHandle("name", []).OpenInputStream();
        Assert.Equal(0, input.Read(new byte[1], 0, 0));
        Assert.Equal(-1, input.ReadByte());
    }

    /// <summary>Not in Java: the methods that the stream has in .NET.</summary>
    [Fact]
    public void TestDotnetStream()
    {
        using FSDataInputStream input = new ByteStreamStateHandle("name", [1, 2, 3, 4, 5]).OpenInputStream();
        Assert.True(input.CanRead);
        Assert.True(input.CanSeek);
        Assert.False(input.CanWrite);
        Assert.Equal(5, input.Length);

        Assert.Equal(1, input.Seek(1, SeekOrigin.Begin));
        Assert.Equal(2, input.ReadByte());
        Assert.Equal(3, input.Seek(1, SeekOrigin.Current));
        Assert.Equal(4, input.ReadByte());
        Assert.Equal(3, input.Seek(-2, SeekOrigin.End));
        Assert.Equal(3, input.Position);
        input.Position = 2;
        Assert.Equal(2, input.GetPos());
        Assert.Equal(3, input.ReadByte());
        Assert.Throws<IOException>(() => input.Seek(1, SeekOrigin.End));
        Assert.Throws<IOException>(() => input.Position = -1);
        Assert.Equal(3, input.Position);

        Assert.Throws<NotSupportedException>(() => input.Write([1], 0, 1));
        Assert.Throws<NotSupportedException>(() => input.SetLength(1));
    }

    [Fact]
    public void TestCollectSizeStats()
    {
        var collector = new StateObjectSizeStatsCollector();
        new ByteStreamStateHandle("name", new byte[5]).CollectSizeStats(collector);
        Assert.Equal(
            new Dictionary<StateObjectLocation, long> { [StateObjectLocation.LocalMemory] = 5 },
            collector.Stats);
    }

    /// <summary>Not in Java: handles are compared by their name.</summary>
    [Fact]
    public void TestEquality()
    {
        var handle = new ByteStreamStateHandle("name", [1, 2]);
        Assert.Equal(new ByteStreamStateHandle("name", [1, 2]), handle);
        Assert.Equal(new ByteStreamStateHandle("name", [1, 2]).GetHashCode(), handle.GetHashCode());
        Assert.NotEqual(new ByteStreamStateHandle("other", [1, 2]), handle);
        Assert.Equal(new PhysicalStateHandleID("name"), handle.StreamStateHandleID);
        Assert.Same(handle.Data, handle.AsBytesIfInMemory());
        Assert.Equal("ByteStreamStateHandle{handleName='name', dataBytes=2}", handle.ToString());
    }
}
