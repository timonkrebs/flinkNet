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

using FlinkNet.Core.Fs.Local;
using FlinkNet.Core.Memory;
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.State.Filesystem;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Runtime.State;

/// <summary>Tests for the <see cref="OperatorStateCheckpointOutputStream"/>.</summary>
public class OperatorStateOutputCheckpointStreamTest
{
    private const int StreamCapacity = 128;

    private static OperatorStateCheckpointOutputStream CreateStream() =>
        new(new TestMemoryCheckpointOutputStream(StreamCapacity));

    private static IOperatorStateHandle? WriteAllTestPartitions(
        OperatorStateCheckpointOutputStream stream, int numPartitions)
    {
        var dataOutputView = new DataOutputViewStreamWrapper(stream);
        for (int i = 0; i < numPartitions; i++)
        {
            Assert.Equal(i, stream.NumberOfPartitions);
            stream.StartNewPartition();
            dataOutputView.WriteInt(i);
        }
        return stream.CloseAndGetHandle();
    }

    [Fact]
    public void TestCloseNotPropagated()
    {
        OperatorStateCheckpointOutputStream stream = CreateStream();
        var innerStream = (TestMemoryCheckpointOutputStream)stream.Delegate;

        stream.Dispose();

        Assert.False(innerStream.IsClosedByTest);
        innerStream.Dispose();
    }

    [Fact]
    public void TestEmptyOperatorStream()
    {
        OperatorStateCheckpointOutputStream stream = CreateStream();
        var innerStream = (TestMemoryCheckpointOutputStream)stream.Delegate;

        IOperatorStateHandle? emptyHandle = stream.CloseAndGetHandle();

        Assert.True(innerStream.IsClosedByTest);
        Assert.Equal(0, stream.NumberOfPartitions);
        Assert.Null(emptyHandle);
    }

    [Fact]
    public void TestWriteReadRoundtrip()
    {
        const int numPartitions = 3;
        OperatorStateCheckpointOutputStream stream = CreateStream();

        IOperatorStateHandle? fullHandle = WriteAllTestPartitions(stream, numPartitions);

        Assert.NotNull(fullHandle);
        Assert.All(
            fullHandle.StateNameToPartitionOffsets.Values,
            metaInfo => Assert.Equal(OperatorStateMode.SplitDistribute, metaInfo.DistributionMode));
        VerifyRead(fullHandle, [0, 1, 2]);
    }

    /// <summary>Not in Java: there, data that belongs to no partition gets lost.</summary>
    [Theory]
    [InlineData(0)]
    [InlineData(3)]
    public void DataWithoutPartitionsIsOnePartition(int initialPosition)
    {
        var innerStream = new TestMemoryCheckpointOutputStream(StreamCapacity);
        innerStream.Write(new byte[initialPosition]);
        var stream = new OperatorStateCheckpointOutputStream(innerStream);
        new DataOutputViewStreamWrapper(stream).WriteInt(42);

        IOperatorStateHandle handle = stream.CloseAndGetHandle()!;

        VerifyRead(handle, [42]);
        OperatorStateMetaInfo metaInfo =
            handle.StateNameToPartitionOffsets[DefaultOperatorStateBackend.DefaultOperatorStateName];
        Assert.Equal([initialPosition], metaInfo.Offsets);
    }

    /// <summary>Not in Java: a closed file can't tell how much has been written.</summary>
    [Fact]
    public void DataWithoutPartitionsInAFile()
    {
        using var temp = new TemporaryFolder();
        OperatorStateCheckpointOutputStream stream = CreateFileStream(temp);
        new DataOutputViewStreamWrapper(stream).WriteInt(42);

        IOperatorStateHandle handle = stream.CloseAndGetHandle()!;

        VerifyRead(handle, [42]);
    }

    /// <summary>Not in Java: data can be written until the last lease has been returned.</summary>
    [Fact]
    public void DataWithoutPartitionsWrittenWithALease()
    {
        using var temp = new TemporaryFolder();
        OperatorStateCheckpointOutputStream stream = CreateFileStream(temp);
        ResourceGuard.Lease lease = stream.AcquireLease();
        IOperatorStateHandle? handle = null;

        TestThread thread = TestThread.Start(() => handle = stream.CloseAndGetHandle());
        thread.WaitUntilWaiting();
        new DataOutputViewStreamWrapper(stream).WriteInt(42);
        lease.Dispose();
        thread.Sync();

        VerifyRead(handle!, [42]);
    }

    /// <summary>Creates a stream that writes everything into a file.</summary>
    private static OperatorStateCheckpointOutputStream CreateFileStream(TemporaryFolder temp) =>
        new(new FsCheckpointStreamFactory.FsCheckpointStateOutputStream(
            temp.NewPath(), LocalFileSystem.SharedInstance, 0, 0, allowRelativePaths: false));

    private static void VerifyRead(IOperatorStateHandle fullHandle, int[] expected)
    {
        using Stream input = fullHandle.OpenInputStream();
        long[] offsets = fullHandle
            .StateNameToPartitionOffsets[DefaultOperatorStateBackend.DefaultOperatorStateName]
            .Offsets;
        var dataInputView = new DataInputViewStreamWrapper(input);
        var values = new List<int>();
        foreach (long offset in offsets)
        {
            input.Seek(offset, SeekOrigin.Begin);
            values.Add(dataInputView.ReadInt());
        }
        Assert.Equal(expected, values);
    }
}
