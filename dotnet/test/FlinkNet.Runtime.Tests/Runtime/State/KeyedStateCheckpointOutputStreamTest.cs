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
using FlinkNet.Runtime.State;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Runtime.State;

/// <summary>Tests for the <see cref="KeyedStateCheckpointOutputStream"/>.</summary>
public class KeyedStateCheckpointOutputStreamTest
{
    private const int StreamCapacity = 128;

    private static KeyedStateCheckpointOutputStream CreateStream(KeyGroupRange keyGroupRange) =>
        new(new TestMemoryCheckpointOutputStream(StreamCapacity), keyGroupRange);

    private static KeyGroupsStateHandle? WriteAllTestKeyGroups(
        KeyedStateCheckpointOutputStream stream, KeyGroupRange keyRange)
    {
        var dataOutputView = new DataOutputViewStreamWrapper(stream);
        foreach (int kg in keyRange)
        {
            stream.StartNewKeyGroup(kg);
            dataOutputView.WriteInt(kg);
        }
        return stream.CloseAndGetHandle();
    }

    [Fact]
    public void TestCloseNotPropagated()
    {
        KeyedStateCheckpointOutputStream stream = CreateStream(new KeyGroupRange(0, 0));
        var innerStream = (TestMemoryCheckpointOutputStream)stream.Delegate;

        stream.Dispose();

        Assert.False(innerStream.IsClosedByTest);
    }

    /// <summary>Not in Java: the other members of a stream in .NET.</summary>
    [Fact]
    public void TestStreamCanOnlyBeWritten()
    {
        var innerStream = new RecordingStreamFactory.RecordingStream(CheckpointedStateScope.Exclusive);
        using var stream = new KeyedStateCheckpointOutputStream(innerStream, new KeyGroupRange(0, 0));

        Assert.Equal((false, false, true), (stream.CanRead, stream.CanSeek, stream.CanWrite));
        Assert.Throws<NotSupportedException>(() => stream.Length);
        Assert.Throws<NotSupportedException>(() => stream.Position);
        Assert.Throws<NotSupportedException>(() => stream.Position = 0);
        Assert.Throws<NotSupportedException>(() => stream.Read(new byte[1], 0, 1));
        Assert.Throws<NotSupportedException>(() => stream.Seek(0, SeekOrigin.Begin));
        Assert.Throws<NotSupportedException>(() => stream.SetLength(0));

        stream.Flush();
        Assert.Equal(1, innerStream.NumFlushes);
    }

    [Fact]
    public void TestEmptyKeyedStream()
    {
        KeyedStateCheckpointOutputStream stream = CreateStream(new KeyGroupRange(0, 2));
        var innerStream = (TestMemoryCheckpointOutputStream)stream.Delegate;

        KeyGroupsStateHandle? emptyHandle = stream.CloseAndGetHandle();

        Assert.True(innerStream.IsClosedByTest);
        Assert.Null(emptyHandle);
    }

    [Fact]
    public void TestWriteReadRoundtrip()
    {
        var keyRange = new KeyGroupRange(0, 2);
        KeyedStateCheckpointOutputStream stream = CreateStream(keyRange);

        KeyGroupsStateHandle? fullHandle = WriteAllTestKeyGroups(stream, keyRange);

        Assert.NotNull(fullHandle);
        VerifyRead(fullHandle, keyRange);
    }

    [Fact]
    public void TestWriteKeyGroupTracking()
    {
        var keyRange = new KeyGroupRange(0, 2);
        KeyedStateCheckpointOutputStream stream = CreateStream(keyRange);
        Assert.Throws<ArgumentException>(() => stream.StartNewKeyGroup(4711));
        Assert.Equal(-1, stream.CurrentKeyGroup);

        var dataOutputView = new DataOutputViewStreamWrapper(stream);
        int previous = -1;
        foreach (int kg in keyRange)
        {
            Assert.False(stream.IsKeyGroupAlreadyStarted(kg));
            Assert.False(stream.IsKeyGroupAlreadyFinished(kg));
            stream.StartNewKeyGroup(kg);
            Assert.Equal(kg, stream.CurrentKeyGroup);
            if (previous != -1)
            {
                Assert.True(stream.IsKeyGroupAlreadyStarted(previous));
                Assert.True(stream.IsKeyGroupAlreadyFinished(previous));
            }
            Assert.True(stream.IsKeyGroupAlreadyStarted(kg));
            Assert.False(stream.IsKeyGroupAlreadyFinished(kg));
            dataOutputView.WriteInt(kg);
            previous = kg;
        }

        KeyGroupsStateHandle? fullHandle = stream.CloseAndGetHandle();

        VerifyRead(fullHandle!, keyRange);
        foreach (int kg in keyRange)
        {
            Assert.Throws<IOException>(() => stream.StartNewKeyGroup(kg));
        }
    }

    [Fact]
    public void TestReadWriteMissingKeyGroups()
    {
        KeyedStateCheckpointOutputStream stream = CreateStream(new KeyGroupRange(0, 2));
        var dataOutputView = new DataOutputViewStreamWrapper(stream);
        stream.StartNewKeyGroup(1);
        dataOutputView.WriteInt(1);

        KeyGroupsStateHandle fullHandle = stream.CloseAndGetHandle()!;

        int count = 0;
        using Stream input = fullHandle.OpenInputStream();
        var dataInputView = new DataInputViewStreamWrapper(input);
        foreach (int kg in fullHandle.KeyGroupRange)
        {
            long offset = fullHandle.GetOffsetForKeyGroup(kg);
            if (offset >= 0)
            {
                input.Seek(offset, SeekOrigin.Begin);
                Assert.Equal(1, dataInputView.ReadInt());
                count++;
            }
        }
        Assert.Equal(1, count);
    }

    /// <summary>Not in Java: the handle is available as soon as the last lease has been returned.</summary>
    [Fact]
    public void ALeaseKeepsTheStreamOpen()
    {
        var keyRange = new KeyGroupRange(0, 0);
        KeyedStateCheckpointOutputStream stream = CreateStream(keyRange);
        ResourceGuard.Lease lease = stream.AcquireLease();
        KeyGroupsStateHandle? handle = null;

        TestThread thread = TestThread.Start(() => handle = stream.CloseAndGetHandle());
        thread.WaitUntilWaiting();
        stream.StartNewKeyGroup(0);
        new DataOutputViewStreamWrapper(stream).WriteInt(0);
        lease.Dispose();
        thread.Sync();

        VerifyRead(handle!, keyRange);
        Assert.Throws<IOException>(stream.AcquireLease);
    }

    /// <summary>Not in Java: there, nobody deletes what has been written if the thread is interrupted while
    /// it waits.</summary>
    [Fact]
    public void AnInterruptedStreamIsClosed()
    {
        KeyedStateCheckpointOutputStream stream = CreateStream(new KeyGroupRange(0, 0));
        var innerStream = (TestMemoryCheckpointOutputStream)stream.Delegate;
        using ResourceGuard.Lease lease = stream.AcquireLease();
        bool isInterrupted = false;

        TestThread thread = TestThread.Start(() =>
        {
            try
            {
                stream.CloseAndGetHandle();
            }
            finally
            {
                try
                {
                    Thread.Sleep(0);
                }
                catch (ThreadInterruptedException)
                {
                    isInterrupted = true;
                }
            }
        });
        thread.WaitUntilWaiting();
        thread.Interrupt();

        IOException e = Assert.Throws<IOException>(thread.Sync);
        Assert.Equal("Interrupted while awaiting handle.", e.Message);
        Assert.True(isInterrupted);
        Assert.True(innerStream.IsClosedByTest);
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void AnEmptyRangeIsNotAllowed() =>
        Assert.Throws<ArgumentException>(() => CreateStream(KeyGroupRange.EmptyKeyGroupRange));

    private static void VerifyRead(KeyGroupsStateHandle fullHandle, KeyGroupRange keyRange)
    {
        int count = 0;
        using Stream input = fullHandle.OpenInputStream();
        var dataInputView = new DataInputViewStreamWrapper(input);
        foreach (int kg in fullHandle.KeyGroupRange)
        {
            input.Seek(fullHandle.GetOffsetForKeyGroup(kg), SeekOrigin.Begin);
            Assert.Equal(kg, dataInputView.ReadInt());
            count++;
        }
        Assert.Equal(keyRange.NumberOfKeyGroups, count);
    }
}
