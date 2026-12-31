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

using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.State;
using FlinkNet.Tests.TestUtils;
using Xunit;

namespace FlinkNet.Tests.Runtime.Checkpoint;

/// <summary><see cref="OperatorSubtaskState"/> test.</summary>
public class OperatorSubtaskStateTest
{
    private static OperatorSubtaskState CreateState(CountingStateHandle[] handles)
    {
        StateObjectCollection<IOperatorStateHandle> OperatorState(CountingStateHandle handle) =>
            StateObjectCollection.Singleton<IOperatorStateHandle>(
                new OperatorStreamStateHandle(new Dictionary<string, OperatorStateMetaInfo>(), handle));

        StateObjectCollection<IKeyedStateHandle> KeyedState(CountingStateHandle handle) =>
            StateObjectCollection.Singleton<IKeyedStateHandle>(
                new KeyGroupsStateHandle(new KeyGroupRangeOffsets(0, 0), handle));

        return new OperatorSubtaskState
        {
            ManagedOperatorState = OperatorState(handles[0]),
            RawOperatorState = OperatorState(handles[1]),
            ManagedKeyedState = KeyedState(handles[2]),
            RawKeyedState = KeyedState(handles[3]),
        };
    }

    private static CountingStateHandle[] CreateHandles() =>
        [new CountingStateHandle(1), new([2, 2]), new([3, 3, 3]), new([4, 4, 4, 4])];

    [Fact]
    public void TestToBuilderCorrectness()
    {
        // given: Initialized operator subtask state.
        OperatorSubtaskState operatorSubtaskState = CreateState(CreateHandles());

        // when: Copy the operator subtask state.
        OperatorSubtaskState operatorSubtaskStateCopy = operatorSubtaskState with { };

        // then: It should be equal to original one.
        Assert.Equal(operatorSubtaskState, operatorSubtaskStateCopy);
        Assert.Equal(operatorSubtaskState.GetHashCode(), operatorSubtaskStateCopy.GetHashCode());

        // changing a part changes the sizes, too
        OperatorSubtaskState withoutKeyedState = operatorSubtaskState with
        {
            ManagedKeyedState = StateObjectCollection.Empty<IKeyedStateHandle>(),
        };
        Assert.NotEqual(operatorSubtaskState, withoutKeyedState);
        Assert.Equal(7, withoutKeyedState.StateSize);
        Assert.Equal(7, withoutKeyedState.CheckpointedSize);
    }

    /// <summary>Java's test only looks at the list of these states.</summary>
    [Fact]
    public void TestGetDiscardables()
    {
        CountingStateHandle[] handles = CreateHandles();

        CreateState(handles).DiscardState();

        Assert.All(handles, handle => Assert.Equal(1, handle.Discarded));
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestSizes()
    {
        OperatorSubtaskState state = CreateState(CreateHandles());

        Assert.Equal(10, state.StateSize);
        Assert.Equal(10, state.CheckpointedSize);
        Assert.True(state.HasState);
        Assert.Contains("stateSize=10, checkpointedSize=10", state.ToString());

        Assert.False(new OperatorSubtaskState().HasState);
        Assert.Equal(0, new OperatorSubtaskState().StateSize);
    }

    /// <summary>Not in Java. A part can be the only one that has state.</summary>
    [Fact]
    public void TestEachPartCounts()
    {
        OperatorSubtaskState state = CreateState(CreateHandles());
        OperatorSubtaskState[] parts =
        [
            new() { ManagedOperatorState = state.ManagedOperatorState },
            new() { RawOperatorState = state.RawOperatorState },
            new() { ManagedKeyedState = state.ManagedKeyedState },
            new() { RawKeyedState = state.RawKeyedState },
        ];

        Assert.All(parts, part => Assert.True(part.HasState));
        Assert.Equal(new long[] { 1, 2, 3, 4 }, parts.Select(part => part.StateSize).ToArray());
        Assert.Equal(new long[] { 1, 2, 3, 4 }, parts.Select(part => part.CheckpointedSize).ToArray());
        Assert.Equal(4, parts.Distinct().Count());
    }

    /// <summary>Not in Java. A failure is only logged, since nobody can do anything about it.</summary>
    [Fact]
    public void TestFailureWhileDiscarding()
    {
        CountingStateHandle[] handles = CreateHandles();
        OperatorSubtaskState state = CreateState(handles) with
        {
            ManagedOperatorState = StateObjectCollection.Singleton<IOperatorStateHandle>(null!),
            RawOperatorState = StateObjectCollection.Singleton<IOperatorStateHandle>(
                new OperatorStreamStateHandle(
                    new Dictionary<string, OperatorStateMetaInfo>(), new FailingStateHandle())),
        };

        state.DiscardState();

        Assert.Equal(1, handles[2].Discarded);
        Assert.Equal(1, handles[3].Discarded);
    }

    private sealed class FailingStateHandle : IStreamStateHandle
    {
        public long StateSize => 0;

        public PhysicalStateHandleID StreamStateHandleID => new("failing");

        public byte[]? AsBytesIfInMemory() => null;

        public void DiscardState() => throw new IOException("expected");

        public FlinkNet.Core.Fs.FSDataInputStream OpenInputStream() => throw new NotSupportedException();
    }
}
