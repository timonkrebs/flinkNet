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
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.State;
using FlinkNet.Tests.TestUtils;
using Xunit;

namespace FlinkNet.Tests.Runtime.Checkpoint;

/// <summary>Tests for <see cref="TaskStateSnapshot"/>.</summary>
public class TaskStateSnapshotTest
{
    private readonly Random _random = new(0x42);

    private OperatorSubtaskState CreateManagedOperatorState() =>
        ManagedOperatorState(StateHandleDummyUtil.CreateNewOperatorStateHandle(2, _random));

    private static OperatorSubtaskState ManagedOperatorState(IOperatorStateHandle handle) =>
        new() { ManagedOperatorState = StateObjectCollection.Singleton(handle) };

    [Fact]
    public void PutGetSubtaskStateByOperatorID()
    {
        var taskStateSnapshot = new TaskStateSnapshot();

        var operatorID1 = new OperatorID();
        var operatorID2 = new OperatorID();
        OperatorSubtaskState operatorSubtaskState1 = CreateManagedOperatorState();
        OperatorSubtaskState operatorSubtaskState2 = CreateManagedOperatorState();
        OperatorSubtaskState operatorSubtaskState1Replace = CreateManagedOperatorState();

        Assert.Null(taskStateSnapshot.GetSubtaskStateByOperatorID(operatorID1));
        Assert.Null(taskStateSnapshot.GetSubtaskStateByOperatorID(operatorID2));
        Assert.Null(taskStateSnapshot.PutSubtaskStateByOperatorID(operatorID1, operatorSubtaskState1));
        Assert.Null(taskStateSnapshot.PutSubtaskStateByOperatorID(operatorID2, operatorSubtaskState2));
        Assert.Same(operatorSubtaskState1, taskStateSnapshot.GetSubtaskStateByOperatorID(operatorID1));
        Assert.Same(operatorSubtaskState2, taskStateSnapshot.GetSubtaskStateByOperatorID(operatorID2));
        Assert.Same(
            operatorSubtaskState1,
            taskStateSnapshot.PutSubtaskStateByOperatorID(operatorID1, operatorSubtaskState1Replace));
        Assert.Same(
            operatorSubtaskState1Replace, taskStateSnapshot.GetSubtaskStateByOperatorID(operatorID1));
        Assert.Equal(2, taskStateSnapshot.SubtaskStateMappings.Count);
    }

    [Fact]
    public void HasState()
    {
        var taskStateSnapshot = new TaskStateSnapshot();
        Assert.False(taskStateSnapshot.HasState);

        var emptyOperatorSubtaskState = new OperatorSubtaskState();
        Assert.False(emptyOperatorSubtaskState.HasState);
        taskStateSnapshot.PutSubtaskStateByOperatorID(new OperatorID(), emptyOperatorSubtaskState);
        Assert.False(taskStateSnapshot.HasState);

        OperatorSubtaskState nonEmptyOperatorSubtaskState = CreateManagedOperatorState();
        Assert.True(nonEmptyOperatorSubtaskState.HasState);
        taskStateSnapshot.PutSubtaskStateByOperatorID(new OperatorID(), nonEmptyOperatorSubtaskState);
        Assert.True(taskStateSnapshot.HasState);
    }

    [Fact]
    public void DiscardState()
    {
        var taskStateSnapshot = new TaskStateSnapshot();
        CountingStateHandle[] handles = [new(), new()];
        foreach (CountingStateHandle handle in handles)
        {
            taskStateSnapshot.PutSubtaskStateByOperatorID(
                new OperatorID(),
                new OperatorSubtaskState
                {
                    ManagedKeyedState = StateObjectCollection.Singleton<IKeyedStateHandle>(
                        new KeyGroupsStateHandle(new KeyGroupRangeOffsets(0, 0), handle)),
                });
        }

        taskStateSnapshot.DiscardState();

        Assert.All(handles, handle => Assert.Equal(1, handle.Discarded));
    }

    [Fact]
    public void GetStateSize()
    {
        var taskStateSnapshot = new TaskStateSnapshot();
        Assert.Equal(0, taskStateSnapshot.StateSize);

        taskStateSnapshot.PutSubtaskStateByOperatorID(new OperatorID(), new OperatorSubtaskState());
        Assert.Equal(0, taskStateSnapshot.StateSize);

        IOperatorStateHandle stateHandle1 = StateHandleDummyUtil.CreateNewOperatorStateHandle(2, _random);
        IOperatorStateHandle stateHandle2 = StateHandleDummyUtil.CreateNewOperatorStateHandle(2, _random);
        taskStateSnapshot.PutSubtaskStateByOperatorID(new OperatorID(), ManagedOperatorState(stateHandle1));
        taskStateSnapshot.PutSubtaskStateByOperatorID(
            new OperatorID(),
            new OperatorSubtaskState { RawOperatorState = StateObjectCollection.Singleton(stateHandle2) });

        Assert.Equal(stateHandle1.StateSize + stateHandle2.StateSize, taskStateSnapshot.StateSize);
        Assert.Equal(taskStateSnapshot.StateSize, taskStateSnapshot.CheckpointedSize);
        var collector = new StateObjectSizeStatsCollector();
        taskStateSnapshot.CollectSizeStats(collector);
        Assert.Equal(taskStateSnapshot.StateSize, collector.Stats.Values.Sum());
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestEquality()
    {
        var operatorID1 = new OperatorID();
        var operatorID2 = new OperatorID();
        OperatorSubtaskState state1 = CreateManagedOperatorState();
        OperatorSubtaskState state2 = CreateManagedOperatorState();
        var snapshot = new TaskStateSnapshot(new Dictionary<OperatorID, OperatorSubtaskState>
        {
            [operatorID1] = state1,
            [operatorID2] = state2,
        });
        var other = new TaskStateSnapshot();
        other.PutSubtaskStateByOperatorID(operatorID2, state2);

        Assert.False(snapshot.Equals(other));
        other.PutSubtaskStateByOperatorID(operatorID1, state2);
        Assert.False(snapshot.Equals(other));
        Assert.NotEqual(snapshot.GetHashCode(), other.GetHashCode());
        other.PutSubtaskStateByOperatorID(operatorID1, state1);
        Assert.Equal(snapshot, other);
        Assert.Equal(snapshot.GetHashCode(), other.GetHashCode());

        Assert.False(new TaskStateSnapshot().Equals(new TaskStateSnapshot(isTaskFinished: true)));
        Assert.False(TaskStateSnapshot.FinishedOnRestore.Equals(new TaskStateSnapshot(isTaskFinished: true)));
        Assert.True(TaskStateSnapshot.FinishedOnRestore.HasState);
    }
}
