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

using FlinkNet.Api.Common.State;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Core.Execution;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Concurrent;
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.State.Hashmap;
using FlinkNet.Runtime.State.Memory;
using FlinkNet.Runtime.State.Storage;
using FlinkNet.Tests.TestUtils;
using Xunit;

namespace FlinkNet.Tests.Runtime.State;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>Tests for the keyed state backend, as created by the <see cref="HashMapStateBackend"/>, with
/// checkpoints in memory.</summary>
public class HashMapStateBackendTest : StateBackendTestBase
{
    protected override IStateBackend GetStateBackend() => new HashMapStateBackend();

    protected override ICheckpointStorage GetCheckpointStorage() => new JobManagerCheckpointStorage();

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestProperties()
    {
        var stateBackend = new HashMapStateBackend();
        Assert.True(stateBackend.SupportsNoClaimRestoreMode);
        Assert.True(stateBackend.SupportsSavepointFormat(SavepointFormatType.Canonical));
        Assert.True(stateBackend.SupportsSavepointFormat(SavepointFormatType.Native));
        Assert.False(stateBackend.UseManagedMemory);
        Assert.Same(stateBackend, stateBackend.Configure(new Configuration()));
        using ICheckpointableKeyedStateBackend<int> backend = CreateKeyedBackend(IntSerializer.Instance);
        Assert.Equal("hashmap", backend.BackendTypeIdentifier);
        Assert.Equal("HeapKeyedStateBackend", backend.ToString());
    }

    /// <summary>Not in Java: a file whose key groups are at other positions than expected leads to an
    /// error, not to wrong state.</summary>
    [Fact]
    public void TestRestoreWithWrongOffsets()
    {
        if (UseSavepoints)
        {
            // their key groups do not start with a number
            return;
        }

        KeyGroupsStateHandle snapshot;
        using (ICheckpointableKeyedStateBackend<int> backend = CreateKeyedBackend(IntSerializer.Instance))
        {
            backend.SetCurrentKey(1);
            GetState(backend, new ValueStateDescriptor<int>("id")).Update(1);
            snapshot = (KeyGroupsStateHandle)RunSnapshot(backend)!;
        }

        KeyGroupRange range = snapshot.KeyGroupRange;
        long[] offsets = [.. range.Select(snapshot.GetOffsetForKeyGroup)];
        (offsets[3], offsets[4]) = (offsets[4], offsets[3]);
        var changed = new KeyGroupsStateHandle(
            new KeyGroupRangeOffsets(range, offsets), snapshot.DelegateStateHandle);
        var exception = Assert.Throws<BackendBuildingException>(
            () => CreateKeyedBackend(IntSerializer.Instance, changed));
        Assert.Equal("Unexpected key-group in restore.", exception.InnerException!.Message);
    }

    /// <summary>Not in Java: snapshots are written by whoever runs them, while the backend can be
    /// used.</summary>
    [Fact]
    public void TestSnapshotsAreAsynchronous()
    {
        var streamFactory = new BlockingStreamFactory();
        using ICheckpointableKeyedStateBackend<int> keyedBackend = CreateKeyedBackend(IntSerializer.Instance);
        keyedBackend.SetCurrentKey(1);
        GetState(keyedBackend, new ValueStateDescriptor<int>("id")).Update(1);
        IRunnableFuture<SnapshotResult<IKeyedStateHandle>> snapshot = StartSnapshot(
            keyedBackend, streamFactory);
        Assert.False(snapshot.Task.IsCompleted);
        Assert.Empty(streamFactory.CreatedStreams);
        snapshot.Run();
        Assert.True(snapshot.Task.IsCompletedSuccessfully);

        using IOperatorStateBackend operatorBackend = CreateOperatorStateBackend();
        operatorBackend.GetListState(new ListStateDescriptor<int>("id")).Add(1);
        IRunnableFuture<SnapshotResult<IOperatorStateHandle>> operatorSnapshot = operatorBackend.Snapshot(
            1, 1, streamFactory, CheckpointOptions.ForCheckpointWithDefaultLocation());
        Assert.False(operatorSnapshot.Task.IsCompleted);
        Assert.Single(streamFactory.CreatedStreams);
        operatorSnapshot.Run();
        Assert.True(operatorSnapshot.Task.IsCompletedSuccessfully);
    }
}

/// <summary>Like <see cref="HashMapStateBackendTest"/>, but with checkpoints in files.</summary>
public class HashMapStateBackendWithFsStorageTest : StateBackendTestBase
{
    protected override IStateBackend GetStateBackend() => new HashMapStateBackend();

    protected override ICheckpointStorage GetCheckpointStorage() =>
        new FileSystemCheckpointStorage(Temp.NewPath(), 0, -1);
}

/// <summary>Like <see cref="HashMapStateBackendTest"/>, but takes savepoints. Not in Java.</summary>
public class HashMapStateBackendWithSavepointsTest : HashMapStateBackendTest
{
    protected override bool UseSavepoints => true;

    /// <summary>A savepoint of Flink itself can have a map with a null value, which many types of .NET do not
    /// know.</summary>
    [Fact]
    public void TestNullValueInMapOfNonNullableType()
    {
        KeyGroupsStateHandle NewSnapshot(int value)
        {
            using ICheckpointableKeyedStateBackend<int> backend = CreateKeyedBackend(IntSerializer.Instance);
            backend.SetCurrentKey(1);
            GetState(backend, new MapStateDescriptor<int, int>("map")).Put(2, value);
            return (KeyGroupsStateHandle)RunSnapshot(backend)!;
        }

        // the value is saved after its length and a flag for null
        KeyGroupsStateHandle snapshot = NewSnapshot(0x12345678);
        byte[] bytes = [.. snapshot.AsBytesIfInMemory()!];
        ReadOnlySpan<byte> savedValue = [0, 0, 0, 5, 0, 0x12, 0x34, 0x56, 0x78];
        int position = bytes.AsSpan().IndexOf(savedValue);
        bytes[position + 4] = 1;
        var changed = new KeyGroupsSavepointStateHandle(
            snapshot.GroupRangeOffsets, new ByteStreamStateHandle("changed", bytes));

        var exception = Assert.Throws<BackendBuildingException>(
            () => CreateKeyedBackend(IntSerializer.Instance, changed));
        Assert.Equal(
            "The savepoint contains a map with a null value, which the type System.Int32 cannot represent. "
                + "Use a nullable type instead.",
            exception.InnerException!.Message);
    }
}
