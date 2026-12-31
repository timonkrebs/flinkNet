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

using FlinkNet.Runtime.State;
using FlinkNet.Runtime.State.Memory;
using FlinkNet.Runtime.State.Storage;
using Xunit;

namespace FlinkNet.Tests.Runtime.State.Memory;

/// <summary>Tests for the <see cref="MemCheckpointStreamFactory.MemoryCheckpointOutputStream"/>.</summary>
public class MemoryCheckpointOutputStreamTest
{
    private static byte[] SomeState() => Enumerable.Range(0, 300).Select(i => (byte)i).ToArray();

    [Fact]
    public void TestOversizedState()
    {
        using var stream = new MemCheckpointStreamFactory.MemoryCheckpointOutputStream(10);
        stream.Write(SomeState());
        var exception = Assert.Throws<IOException>(() => stream.CloseAndGetHandle());
        Assert.Contains("Size=300, maxSize=10", exception.Message);
    }

    /// <summary>Not in Java: state may have exactly the maximum size.</summary>
    [Fact]
    public void TestMaximumSize()
    {
        using var stream = new MemCheckpointStreamFactory.MemoryCheckpointOutputStream(300);
        stream.Write(SomeState());
        Assert.Equal(300, stream.CloseAndGetHandle()!.StateSize);

        CheckpointStateOutputStream larger = new MemCheckpointStreamFactory(300)
            .CreateCheckpointStateOutputStream(CheckpointedStateScope.Exclusive);
        larger.Write(SomeState());
        larger.WriteByte(1);
        Assert.Throws<IOException>(() => larger.CloseAndGetHandle());
    }

    /// <summary>Not in Java: what a stream that can only be written supports in .NET.</summary>
    [Fact]
    public void TestDotnetStream()
    {
        using var stream = new MemCheckpointStreamFactory.MemoryCheckpointOutputStream(300);
        Assert.True(stream.CanWrite);
        Assert.False(stream.CanRead);
        Assert.False(stream.CanSeek);

        stream.Write(SomeState(), 10, 5);
        Assert.Equal(5, stream.Length);
        Assert.Equal(5, stream.Position);
        Assert.Throws<NotSupportedException>(() => stream.Position = 1);
        Assert.Throws<NotSupportedException>(() => stream.Read(new byte[1], 0, 1));
        Assert.Throws<NotSupportedException>(() => stream.Seek(0, SeekOrigin.Begin));
        Assert.Throws<NotSupportedException>(() => stream.SetLength(1));
        Assert.Throws<ArgumentOutOfRangeException>(() => stream.Write(new byte[1], 0, 2));
        Assert.Throws<ArgumentNullException>(() => stream.Write(null!, 0, 0));

        // nothing is buffered
        stream.Flush();
        stream.Sync();
        Assert.Equal([10, 11, 12, 13, 14], stream.CloseAndGetBytes());
    }

    [Fact]
    public void TestStateStream()
    {
        using var stream = new MemCheckpointStreamFactory.MemoryCheckpointOutputStream(
            JobManagerCheckpointStorage.DefaultMaxStateSize);
        stream.Write(SomeState());
        Assert.Equal(300, stream.GetPos());

        IStreamStateHandle handle = stream.CloseAndGetHandle()!;
        Assert.Equal(SomeState(), Assert.IsType<ByteStreamStateHandle>(handle).Data);
        Assert.Equal(300, handle.StateSize);
        using Stream input = handle.OpenInputStream();
        var read = new byte[300];
        input.ReadExactly(read);
        Assert.Equal(SomeState(), read);
        Assert.Equal(-1, input.ReadByte());
    }

    /// <summary>Not in Java: without any data there is no handle, and a closed stream can't be used any
    /// more.</summary>
    [Fact]
    public void TestEmptyAndClosedStream()
    {
        using (var empty = new MemCheckpointStreamFactory.MemoryCheckpointOutputStream(10))
        {
            Assert.Null(empty.CloseAndGetHandle());
        }

        using var stream = new MemCheckpointStreamFactory.MemoryCheckpointOutputStream(10);
        stream.WriteByte(1);
        Assert.False(stream.IsClosed);
        stream.Dispose();
        Assert.True(stream.IsClosed);
        Assert.Throws<IOException>(() => stream.WriteByte(1));
        Assert.Throws<IOException>(() => stream.Write([1, 2]));
        Assert.Throws<IOException>(() => stream.CloseAndGetHandle());
    }
}
