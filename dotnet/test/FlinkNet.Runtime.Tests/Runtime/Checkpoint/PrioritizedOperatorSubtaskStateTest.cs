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

using System.Diagnostics.CodeAnalysis;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.State;
using Xunit;
using static FlinkNet.Tests.Runtime.Checkpoint.StateHandleDummyUtil;

namespace FlinkNet.Tests.Runtime.Checkpoint;

/// <summary><see cref="PrioritizedOperatorSubtaskState"/> test.</summary>
public class PrioritizedOperatorSubtaskStateTest
{
    private readonly Random _random = new(0x42);

    private static bool TryComputeMixedAlternative(
        IKeyedStateHandle[] jobManagerState,
        IKeyedStateHandle[][] alternatives,
        [NotNullWhen(true)] out StateObjectCollection<IKeyedStateHandle>? result) =>
        PrioritizedOperatorSubtaskState.TryComputeMixedLocalAndRemoteAlternative(
            new StateObjectCollection<IKeyedStateHandle>(jobManagerState),
            alternatives.Select(handles => new StateObjectCollection<IKeyedStateHandle>(handles)),
            handle => handle.KeyGroupRange,
            out result);

    [Fact]
    public void TestTryCreateMixedLocalAndRemoteAlternative()
    {
        IKeyedStateHandle remote0 = CreateKeyedStateHandleFromSeed(0);
        IKeyedStateHandle remote1 = CreateKeyedStateHandleFromSeed(1);
        IKeyedStateHandle remote2 = CreateKeyedStateHandleFromSeed(2);
        IKeyedStateHandle remote3 = CreateKeyedStateHandleFromSeed(3);

        IKeyedStateHandle local0 = CreateKeyedStateHandleFromSeed(0);
        IKeyedStateHandle local3A = CreateKeyedStateHandleFromSeed(3);

        IKeyedStateHandle local1 = CreateKeyedStateHandleFromSeed(1);
        IKeyedStateHandle local3B = CreateKeyedStateHandleFromSeed(3);
        IKeyedStateHandle local5 = CreateKeyedStateHandleFromSeed(5);

        Assert.True(TryComputeMixedAlternative(
            [remote0, remote1, remote2, remote3],
            [[local0, local3A], [], [local1, local3B, local5]],
            out StateObjectCollection<IKeyedStateHandle>? result));

        AssertSameContentUnordered(new([local0, local1, remote2, local3A]), result);
    }

    [Fact]
    public void TestTryCreateMixedLocalAndRemoteAlternativeEmptyAlternative()
    {
        IKeyedStateHandle[] jmState = Enumerable.Range(0, 4).Select(CreateKeyedStateHandleFromSeed).ToArray();

        Assert.False(TryComputeMixedAlternative(jmState, [], out _));
        Assert.False(TryComputeMixedAlternative(jmState, [[]], out _));
    }

    [Fact]
    public void TestTryCreateMixedLocalAndRemoteAlternativeEmptyJMState()
    {
        IKeyedStateHandle[] alternativeA =
            [CreateKeyedStateHandleFromSeed(0), CreateKeyedStateHandleFromSeed(3)];

        Assert.False(TryComputeMixedAlternative([], [alternativeA], out _));
        Assert.False(TryComputeMixedAlternative([], [], out _));
    }

    /// <summary>This tests attempts to test (almost) the full space of significantly different options for
    /// verifying and prioritizing <see cref="OperatorSubtaskState"/> options for local recovery over
    /// primary/remote state handles.</summary>
    [Fact]
    public void TestPrioritization()
    {
        for (int i = 0; i < 81; ++i) // 3^4 possible configurations.
        {
            OperatorSubtaskState primary = GenerateForConfiguration(i);

            for (int j = 0; j < 9; ++j) // we test 3^2 configurations.
            {
                var modeFirst = (AlternativeMode)(j % 3);
                OperatorSubtaskState bestAlternative = CreateAlternative(modeFirst, primary);
                var modeSecond = (AlternativeMode)(j / 3 % 3);
                OperatorSubtaskState secondBestAlternative = CreateAlternative(modeSecond, primary);

                OperatorSubtaskState[] orderedAlternatives = [bestAlternative, secondBestAlternative];
                var validAlternatives = new List<OperatorSubtaskState>();
                if (modeFirst == AlternativeMode.OneValidStateHandle)
                {
                    validAlternatives.Add(bestAlternative);
                }
                if (modeSecond == AlternativeMode.OneValidStateHandle)
                {
                    validAlternatives.Add(secondBestAlternative);
                }
                validAlternatives.Add(primary);

                PrioritizedOperatorSubtaskState actual =
                    PrioritizedOperatorSubtaskState.Create(primary, orderedAlternatives);

                CheckOperatorState(s => s.ManagedOperatorState, actual.PrioritizedManagedOperatorState);
                CheckOperatorState(s => s.RawOperatorState, actual.PrioritizedRawOperatorState);
                CheckKeyedState(s => s.ManagedKeyedState, actual.PrioritizedManagedKeyedState);
                CheckKeyedState(s => s.RawKeyedState, actual.PrioritizedRawKeyedState);
                Assert.Same(primary.ManagedOperatorState, actual.JobManagerManagedOperatorState);
                Assert.Same(primary.RawOperatorState, actual.JobManagerRawOperatorState);
                Assert.Same(primary.ManagedKeyedState, actual.JobManagerManagedKeyedState);
                Assert.Same(primary.RawKeyedState, actual.JobManagerRawKeyedState);

                void CheckOperatorState(
                    Func<OperatorSubtaskState, StateObjectCollection<IOperatorStateHandle>> getState,
                    IReadOnlyList<StateObjectCollection<IOperatorStateHandle>> prioritized)
                {
                    IEnumerable<OperatorSubtaskState> expected =
                        getState(primary).Count == 1 ? validAlternatives : [primary];
                    Assert.Equal(expected.Select(getState), prioritized, ReferenceEqualityComparer.Instance);
                }

                void CheckKeyedState(
                    Func<OperatorSubtaskState, StateObjectCollection<IKeyedStateHandle>> getState,
                    IReadOnlyList<StateObjectCollection<IKeyedStateHandle>> prioritized)
                {
                    Assert.InRange(prioritized.Count, 1, 2);
                    AssertSameContentUnordered(
                        ComputeExpectedMixedState(orderedAlternatives, primary, getState), prioritized[0]);
                    AssertSameContentUnordered(getState(primary), prioritized[^1]);
                }
            }
        }
    }

    /// <summary>xUnit compares the elements of collections in order.</summary>
    private static void AssertSameContentUnordered(
        StateObjectCollection<IKeyedStateHandle> expected, StateObjectCollection<IKeyedStateHandle> actual) =>
        Assert.True(expected.Equals(actual), $"expected {expected}, but was {actual}");

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestRestoredCheckpointId()
    {
        PrioritizedOperatorSubtaskState notRestored = PrioritizedOperatorSubtaskState.EmptyNotRestored;
        Assert.False(notRestored.IsRestored);
        Assert.Null(notRestored.RestoredCheckpointId);
        Assert.Empty(Assert.Single(notRestored.PrioritizedManagedKeyedState));

        PrioritizedOperatorSubtaskState restored = PrioritizedOperatorSubtaskState.Empty(7);
        Assert.True(restored.IsRestored);
        Assert.Equal(7, restored.RestoredCheckpointId);
        Assert.Empty(Assert.Single(restored.PrioritizedRawOperatorState));
        Assert.True(PrioritizedOperatorSubtaskState.Empty(0).IsRestored);
    }

    /// <summary>Generator for all 3^4 = 81 possible configurations of a OperatorSubtaskState: - 4 different
    /// sub-states: managed/raw + operator/keyed. - 3 different options per sub-state: empty (simulate no
    /// state), single handle (simulate recovery), 2 handles (simulate e.g. rescaling)</summary>
    private OperatorSubtaskState GenerateForConfiguration(int conf)
    {
        StateObjectCollection<IOperatorStateHandle> GenerateOperatorState(int mode) =>
            new(Enumerable.Range(0, mode).Select(_ => CreateNewOperatorStateHandle(2, _random)).ToArray());

        StateObjectCollection<IKeyedStateHandle> GenerateKeyedState(int mode) => mode switch
        {
            0 => StateObjectCollection.Empty<IKeyedStateHandle>(),
            1 => StateObjectCollection.Singleton(CreateNewKeyedStateHandle(new KeyGroupRange(0, 4))),
            _ => new StateObjectCollection<IKeyedStateHandle>(
            [
                CreateNewKeyedStateHandle(new KeyGroupRange(0, 2)),
                CreateNewKeyedStateHandle(new KeyGroupRange(3, 4)),
            ]),
        };

        return new OperatorSubtaskState
        {
            ManagedOperatorState = GenerateOperatorState(conf % 3),
            RawOperatorState = GenerateOperatorState(conf / 3 % 3),
            ManagedKeyedState = GenerateKeyedState(conf / 9 % 3),
            RawKeyedState = GenerateKeyedState(conf / 27 % 3),
        };
    }

    private enum AlternativeMode
    {
        /// <summary>mode 0: one valid state handle (deep copy of original).</summary>
        OneValidStateHandle,

        /// <summary>mode 1: empty StateHandleCollection.</summary>
        EmptyStateHandleCollection,

        /// <summary>mode 2: one invalid state handle (e.g. wrong key group, different meta data).</summary>
        OneInvalidStateHandle,
    }

    private OperatorSubtaskState CreateAlternative(AlternativeMode mode, OperatorSubtaskState primaryOriginal)
    {
        switch (mode)
        {
            case AlternativeMode.OneValidStateHandle:
                return new OperatorSubtaskState
                {
                    ManagedOperatorState = CopyFirst(primaryOriginal.ManagedOperatorState, DeepDummyCopy),
                    RawOperatorState = CopyFirst(primaryOriginal.RawOperatorState, DeepDummyCopy),
                    ManagedKeyedState = CopyFirst(primaryOriginal.ManagedKeyedState, DeepDummyCopy),
                    RawKeyedState = CopyFirst(primaryOriginal.RawKeyedState, DeepDummyCopy),
                };
            case AlternativeMode.EmptyStateHandleCollection:
                return new OperatorSubtaskState();
            default:
                var otherRange = new KeyGroupRange(8, 16);
                return new OperatorSubtaskState
                {
                    ManagedOperatorState = new([CreateNewOperatorStateHandle(2, _random)]),
                    RawOperatorState = new([CreateNewOperatorStateHandle(2, _random)]),
                    ManagedKeyedState = new([CreateNewKeyedStateHandle(otherRange)]),
                    RawKeyedState = new([CreateNewKeyedStateHandle(otherRange)]),
                };
        }
    }

    /// <summary>Creates a deep copy of the first state object in the given collection, or an empty one if the
    /// collection is empty.</summary>
    private static StateObjectCollection<T> CopyFirst<T>(StateObjectCollection<T> original, Func<T, T> copy)
        where T : class, IStateObject =>
        original.Count == 0
            ? StateObjectCollection.Empty<T>()
            : StateObjectCollection.Singleton(copy(original.First()));

    private static StateObjectCollection<IKeyedStateHandle> ComputeExpectedMixedState(
        OperatorSubtaskState[] orderedAlternatives,
        OperatorSubtaskState primaryAndFallback,
        Func<OperatorSubtaskState, StateObjectCollection<IKeyedStateHandle>> getState)
    {
        Dictionary<KeyGroupRange, IKeyedStateHandle> map =
            getState(primaryAndFallback).ToDictionary(handle => handle.KeyGroupRange);
        foreach (IKeyedStateHandle handle in orderedAlternatives.Reverse().SelectMany(getState))
        {
            if (map.ContainsKey(handle.KeyGroupRange))
            {
                map[handle.KeyGroupRange] = handle;
            }
        }
        return new StateObjectCollection<IKeyedStateHandle>([.. map.Values]);
    }
}
