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

using FlinkNet.Api.Common;
using FlinkNet.Api.Common.State;
using FlinkNet.Core.Fs;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Concurrent;
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.State.Memory;
using Xunit;

namespace FlinkNet.Tests.Runtime.State;

/// <summary>
/// Tests for the <see cref="OperatorStateRestoreOperation"/>.
///
/// <para>PORT NOTE: Java runs them also with compressed snapshots, which the port does not support
/// yet.</para>
/// </summary>
public class OperatorStateRestoreOperationTest
{
    private static readonly Dictionary<string, string[]> NoListStates = [];
    private static readonly Dictionary<string, Dictionary<string, string>> NoBroadcastStates = [];

    private static DefaultOperatorStateBackend CreateBackend(params IOperatorStateHandle[] stateHandles) =>
        new DefaultOperatorStateBackendBuilder(
            new ExecutionConfig(), false, stateHandles, new CloseableRegistry())
            .Build();

    private static IOperatorStateHandle CreateOperatorStateHandle(
        Dictionary<string, string[]> listStates,
        Dictionary<string, Dictionary<string, string>> broadcastStates)
    {
        using DefaultOperatorStateBackend backend = CreateBackend();
        foreach ((string stateName, string[] elements) in listStates)
        {
            backend.GetListState(new ListStateDescriptor<string>(stateName)).AddAll(elements);
        }

        foreach ((string stateName, Dictionary<string, string> entries) in broadcastStates)
        {
            backend.GetBroadcastState(new MapStateDescriptor<string, string>(stateName)).PutAll(entries);
        }

        return FutureUtils.RunIfNotDoneAndGet(
                backend.Snapshot(
                    1,
                    1,
                    new MemCheckpointStreamFactory(4096),
                    CheckpointOptions.ForCheckpointWithDefaultLocation()))!
            .JobManagerOwnedSnapshot!;
    }

    private static void VerifyOperatorStateHandle(
        IOperatorStateHandle[] stateHandles,
        Dictionary<string, string[]> listStates,
        Dictionary<string, Dictionary<string, string>> broadcastStates)
    {
        using DefaultOperatorStateBackend backend = CreateBackend(stateHandles);
        Assert.Equal(listStates.Keys.Order(), backend.GetRegisteredStateNames().Order());
        Assert.Equal(broadcastStates.Keys.Order(), backend.GetRegisteredBroadcastStateNames().Order());
        foreach ((string stateName, string[] elements) in listStates)
        {
            for (int i = 0; i < 2; i++)
            {
                Assert.Equal(
                    elements, backend.GetListState(new ListStateDescriptor<string>(stateName)).Get());
            }
        }

        foreach ((string stateName, Dictionary<string, string> entries) in broadcastStates)
        {
            IBroadcastState<string, string> state =
                backend.GetBroadcastState(new MapStateDescriptor<string, string>(stateName));
            Assert.Equal(entries, state.Entries().ToDictionary(entry => entry.Key, entry => entry.Value));
        }
    }

    [Fact]
    public void TestRestoringMixedOperatorState()
    {
        Dictionary<string, string[]> listStates = new()
        {
            ["s1"] = ["foo1", "foo2", "foo3"],
            ["s2"] = ["bar1", "bar2", "bar3"],
        };
        Dictionary<string, Dictionary<string, string>> broadcastStates = new()
        {
            ["a1"] = new() { ["foo"] = "bar" },
            ["a2"] = new() { ["bar"] = "foo" },
        };
        IOperatorStateHandle stateHandle = CreateOperatorStateHandle(listStates, broadcastStates);
        VerifyOperatorStateHandle([stateHandle], listStates, broadcastStates);
    }

    /// <summary>PORT NOTE: Java's test uses the same elements for both handles.</summary>
    [Fact]
    public void TestMergeOperatorState()
    {
        Dictionary<string, string[]> firstListStates = new()
        {
            ["s1"] = ["foo1", "foo2", "foo3"],
            ["s2"] = ["bar1", "bar2", "bar3"],
        };
        Dictionary<string, string[]> secondListStates = new()
        {
            ["s1"] = ["foo4", "foo5", "foo6"],
            ["s2"] = ["bar1", "bar2", "bar3"],
            ["s3"] = ["other"],
        };
        VerifyOperatorStateHandle(
            [
                CreateOperatorStateHandle(firstListStates, NoBroadcastStates),
                CreateOperatorStateHandle(secondListStates, NoBroadcastStates),
            ],
            new()
            {
                ["s1"] = ["foo1", "foo2", "foo3", "foo4", "foo5", "foo6"],
                ["s2"] = ["bar1", "bar2", "bar3", "bar1", "bar2", "bar3"],
                ["s3"] = ["other"],
            },
            NoBroadcastStates);
    }

    [Fact]
    public void TestEmptyPartitionedOperatorState()
    {
        Dictionary<string, string[]> listStates = new() { ["bufferState"] = [], ["offsetState"] = ["foo"] };
        Dictionary<string, Dictionary<string, string>> broadcastStates = new() { ["whateverState"] = [] };
        IOperatorStateHandle stateHandle = CreateOperatorStateHandle(listStates, broadcastStates);
        VerifyOperatorStateHandle([stateHandle], listStates, broadcastStates);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(5)]
    [InlineData(10)]
    public void TestRepartitionOperatorState(int newParallelism)
    {
        Dictionary<string, string[]> listStates = new()
        {
            ["bufferState"] = [.. Enumerable.Range(0, 10).Select(i => "foo" + i)],
            ["offsetState"] = [.. Enumerable.Range(0, 10).Select(i => "bar" + i)],
        };
        IOperatorStateHandle stateHandle = CreateOperatorStateHandle(listStates, NoBroadcastStates);
        IReadOnlyList<IReadOnlyList<IOperatorStateHandle>> repartitioned =
            RoundRobinOperatorStateRepartitioner.Instance.RepartitionState(
                [[stateHandle]], 1, newParallelism);
        for (int i = 0; i < newParallelism; i++)
        {
            // it only works in case there is no remainder
            int size = 10 / newParallelism;
            VerifyOperatorStateHandle(
                [.. repartitioned[i]],
                listStates.ToDictionary(
                    state => state.Key, state => state.Value[(i * size)..((i + 1) * size)]),
                NoBroadcastStates);
        }
    }

    [Fact]
    public void TestRestoreAvoidsRedundantSeeksForSequentialOffsets()
    {
        Dictionary<string, string[]> listStates = new()
        {
            ["s1"] = [.. Enumerable.Range(0, 100).Select(i => "v" + i)],
        };
        IOperatorStateHandle stateHandle = CreateOperatorStateHandle(listStates, NoBroadcastStates);
        var countingSeeks = new CountingSeeksHandle(stateHandle.DelegateStateHandle);
        VerifyOperatorStateHandle(
            [new OperatorStreamStateHandle(stateHandle.StateNameToPartitionOffsets, countingSeeks)],
            listStates,
            NoBroadcastStates);
        Assert.InRange(countingSeeks.Seeks, 0, 1);
    }

    /// <summary>Not in Java: the file is closed, also if its content is wrong.</summary>
    [Fact]
    public void TestRestoreWrongFile()
    {
        var stateHandle = new CountingSeeksHandle(
            new ByteStreamStateHandle("wrong", [1, 2, 3, 4, 5, 6, 7, 8]));
        var exception = Assert.Throws<BackendBuildingException>(
            () => CreateBackend(new OperatorStreamStateHandle(
                new Dictionary<string, OperatorStateMetaInfo>(), stateHandle)));
        Assert.Equal("Failed when trying to restore operator state backend", exception.Message);
        Assert.IsAssignableFrom<IOException>(exception.InnerException);
        Assert.Equal(1, stateHandle.ClosedStreams);
        VerifyOperatorStateHandle([], NoListStates, NoBroadcastStates);
    }

    /// <summary>Counts how often the position in the file is changed.</summary>
    private sealed class CountingSeeksHandle(IStreamStateHandle handle) : IStreamStateHandle
    {
        public int Seeks { get; private set; }

        public int ClosedStreams { get; private set; }

        public PhysicalStateHandleID StreamStateHandleID => handle.StreamStateHandleID;

        public long StateSize => handle.StateSize;

        public void DiscardState() => handle.DiscardState();

        public byte[]? AsBytesIfInMemory() => null;

        public FSDataInputStream OpenInputStream() => new CountingSeeksStream(this, handle.OpenInputStream());

        private sealed class CountingSeeksStream(CountingSeeksHandle handle, FSDataInputStream stream)
            : FSDataInputStreamWrapper(stream)
        {
            public override void Seek(long desired)
            {
                handle.Seeks++;
                base.Seek(desired);
            }

            protected override void Dispose(bool disposing)
            {
                handle.ClosedStreams++;
                base.Dispose(disposing);
            }
        }
    }
}
