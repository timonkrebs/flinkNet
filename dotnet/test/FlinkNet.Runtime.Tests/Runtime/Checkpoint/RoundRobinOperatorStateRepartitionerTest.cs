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
using FlinkNet.Runtime.State.Memory;
using Xunit;

namespace FlinkNet.Tests.Runtime.Checkpoint;

/// <summary>Tests for the <see cref="RoundRobinOperatorStateRepartitioner"/>. In Java, they are a part of
/// <c>StateAssignmentOperationTest</c>.</summary>
public class RoundRobinOperatorStateRepartitionerTest
{
    private static OperatorStreamStateHandle NewHandle(
        string name, params (string Name, OperatorStateMode Mode, long[] Offsets)[] states) =>
        new(
            states.ToDictionary(
                state => state.Name, state => new OperatorStateMetaInfo(state.Offsets, state.Mode)),
            new ByteStreamStateHandle(name, new byte[130]));

    private static IReadOnlyList<IReadOnlyList<IOperatorStateHandle>> Repartition(
        IReadOnlyList<IOperatorStateHandle[]> states, int newParallelism)
    {
        IReadOnlyList<IReadOnlyList<IOperatorStateHandle>> result =
            RoundRobinOperatorStateRepartitioner.Instance.RepartitionState(
                states, states.Count, newParallelism);
        Assert.Equal(newParallelism, result.Count);
        return result;
    }

    /// <summary>Returns for each subtask the state that it has, as "file:state[offsets]".</summary>
    private static IReadOnlyList<string> Describe(
        IReadOnlyList<IReadOnlyList<IOperatorStateHandle>> states) =>
        [.. states.Select(handles => string.Join(
            " ",
            from handle in handles
            from state in handle.StateNameToPartitionOffsets
            select $"{((ByteStreamStateHandle)handle.DelegateStateHandle).HandleName}:{state.Key}"
                + $"[{string.Join(",", state.Value.Offsets)}]"))];

    [Fact]
    public void TestRepartitionSplitDistributeStates()
    {
        IOperatorStateHandle[][] states =
        [
            [NewHandle("test1", ("t-1", OperatorStateMode.SplitDistribute, [0, 10]))],
            [NewHandle("test2", ("t-2", OperatorStateMode.SplitDistribute, [0, 15]))],
        ];
        Assert.Equal(
            ["test1:t-1[0] test2:t-2[15]", "test1:t-1[10]", "test2:t-2[0]"],
            Describe(Repartition(states, 3)));
        Assert.Equal(["test1:t-1[0,10] test2:t-2[0,15]"], Describe(Repartition(states, 1)));

        // not rescale
        Assert.Same(states, Repartition(states, 2));
    }

    /// <summary>Not in Java: all elements are assigned, evenly and in their order.</summary>
    [Theory]
    [InlineData(1, 5)]
    [InlineData(3, 4)]
    [InlineData(4, 3)]
    [InlineData(7, 2)]
    [InlineData(5, 1)]
    public void TestSplitDistributeEvenly(int oldParallelism, int newParallelism)
    {
        var random = new Random(1);
        string[] names = ["s1", "s2", "s3"];
        IOperatorStateHandle[][] states =
        [
            .. Enumerable.Range(0, oldParallelism).Select(subtask => new IOperatorStateHandle[]
            {
                NewHandle(
                    "file" + subtask,
                    [.. names.Select(name => (
                        name,
                        OperatorStateMode.SplitDistribute,
                        Enumerable.Range(0, random.Next(5)).Select(i => (long)i).ToArray()))]),
            }),
        ];

        static List<(IStreamStateHandle Handle, long Offset)> GetElements(
            IEnumerable<IOperatorStateHandle> handles, string name) =>
            [..
                from handle in handles
                where handle.StateNameToPartitionOffsets.ContainsKey(name)
                from offset in handle.StateNameToPartitionOffsets[name].Offsets
                select (handle.DelegateStateHandle, offset)];

        IReadOnlyList<IReadOnlyList<IOperatorStateHandle>> result = Repartition(states, newParallelism);
        foreach (string name in names)
        {
            // the instances that get one element more than others change, so that the order starts with one
            // of them
            List<(IStreamStateHandle Handle, long Offset)>[] elements =
                [.. result.Select(handles => GetElements(handles, name))];
            List<(IStreamStateHandle Handle, long Offset)> all = GetElements(states.SelectMany(h => h), name);
            Assert.Contains(
                Enumerable.Range(0, newParallelism),
                start => all.SequenceEqual(elements[start..].Concat(elements[..start]).SelectMany(e => e)));
            Assert.InRange(elements.Max(e => e.Count) - elements.Min(e => e.Count), 0, 1);
        }

        // the total number of elements is also distributed evenly
        int[] counts = [.. result.Select(handles => names.Sum(name => GetElements(handles, name).Count))];
        Assert.InRange(counts.Max() - counts.Min(), 0, 1);
    }

    [Fact]
    public void TestRepartitionUnionState()
    {
        IOperatorStateHandle[][] states =
        [
            [NewHandle(
                "test1", ("t-3", OperatorStateMode.Union, [0]), ("t-4", OperatorStateMode.Union, [22, 44]))],
            [NewHandle("test2", ("t-3", OperatorStateMode.Union, [0]))],
        ];
        const string All = "test1:t-3[0] test1:t-4[22,44] test2:t-3[0]";
        Assert.Equal([All, All, All], Describe(Repartition(states, 3)));
        Assert.Equal([All], Describe(Repartition(states, 1)));
        Assert.Equal([All, All], Describe(Repartition(states, 2)));
    }

    [Fact]
    public void TestRepartitionBroadcastState()
    {
        IOperatorStateHandle[][] states =
        [
            [NewHandle(
                "test1",
                ("t-5", OperatorStateMode.Broadcast, [0, 10, 20]),
                ("t-6", OperatorStateMode.Broadcast, [30, 40, 50]))],
            [NewHandle(
                "test2",
                ("t-5", OperatorStateMode.Broadcast, [0, 10, 20]),
                ("t-6", OperatorStateMode.Broadcast, [30, 40, 50]))],
        ];
        const string First = "test1:t-5[0,10,20] test1:t-6[30,40,50]";
        const string Second = "test2:t-5[0,10,20] test2:t-6[30,40,50]";
        Assert.Equal([First, Second, First], Describe(Repartition(states, 3)));
        Assert.Equal([First], Describe(Repartition(states, 1)));
        Assert.Same(states, Repartition(states, 2));
    }

    /// <summary>If some subtasks have finished, they need the broadcast state of another one. PORT NOTE: in
    /// Java, these are <c>testPartiallyReported</c>, <c>testRepartitionBroadcastStateWithNullSubtaskState</c>
    /// and <c>testRepartitionBroadcastStateWithEmptySubtaskState</c>.</summary>
    [Fact]
    public void TestRepartitionBroadcastStateWithoutSubtaskState()
    {
        IOperatorStateHandle[][] states =
        [
            [],
            [NewHandle(
                "test1",
                ("t-5", OperatorStateMode.Broadcast, [0, 10, 20]),
                ("t-6", OperatorStateMode.Broadcast, [30, 40, 50]))],
        ];
        const string First = "test1:t-5[0,10,20] test1:t-6[30,40,50]";
        Assert.Equal([First, First, First], Describe(Repartition(states, 3)));
        Assert.Equal([First], Describe(Repartition(states, 1)));
        Assert.Equal([First, First], Describe(Repartition(states, 2)));
    }

    /// <summary>Verify repartition logic on partitionable states with all modes.</summary>
    [Fact]
    public void TestReDistributeCombinedPartitionableStates()
    {
        IOperatorStateHandle[][] states =
        [
            [NewHandle(
                "test1",
                ("t-1", OperatorStateMode.Union, [0]),
                ("t-2", OperatorStateMode.Union, [22, 44]),
                ("t-3", OperatorStateMode.SplitDistribute, [52, 63]),
                ("t-4", OperatorStateMode.Broadcast, [67, 74, 75]),
                ("t-5", OperatorStateMode.Broadcast, [77, 88, 92]),
                ("t-6", OperatorStateMode.Broadcast, [101, 123, 127]))],
            [NewHandle(
                "test2",
                ("t-1", OperatorStateMode.Union, [0]),
                ("t-4", OperatorStateMode.Broadcast, [20, 27, 28]),
                ("t-5", OperatorStateMode.Broadcast, [30, 44, 48]),
                ("t-6", OperatorStateMode.Broadcast, [57, 79, 83]))],
        ];
        const string Broadcast1 = "test1:t-4[67,74,75] test1:t-5[77,88,92] test1:t-6[101,123,127]";
        const string Broadcast2 = "test2:t-4[20,27,28] test2:t-5[30,44,48] test2:t-6[57,79,83]";
        const string Union1 = "test1:t-1[0] test1:t-2[22,44]";
        const string Union2 = "test2:t-1[0]";

        // rescale up case, parallelism 2 --> 3
        Assert.Equal(
            [
                $"test1:t-3[52] {Union1} {Broadcast1} {Union2}",
                $"test1:t-3[63] {Union1} {Union2} {Broadcast2}",
                $"{Union1} {Broadcast1} {Union2}",
            ],
            Describe(Repartition(states, 3)));

        // rescale down case, parallelism 2 --> 1
        Assert.Equal(
            [$"test1:t-3[52,63] {Union1} {Broadcast1} {Union2}"], Describe(Repartition(states, 1)));

        // not rescale
        Assert.Equal(
            [$"{Union1} test1:t-3[52,63] {Broadcast1} {Union2}", $"{Union1} {Union2} {Broadcast2}"],
            Describe(Repartition(states, 2)));
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestInvalidParallelism()
    {
        RoundRobinOperatorStateRepartitioner repartitioner = RoundRobinOperatorStateRepartitioner.Instance;
        Assert.Throws<ArgumentOutOfRangeException>(() => repartitioner.RepartitionState([[]], 1, 0));
        Assert.Throws<ArgumentException>(() => repartitioner.RepartitionState([[]], 2, 1));
        Assert.Throws<ArgumentNullException>(() => repartitioner.RepartitionState(null!, 1, 1));
    }
}
