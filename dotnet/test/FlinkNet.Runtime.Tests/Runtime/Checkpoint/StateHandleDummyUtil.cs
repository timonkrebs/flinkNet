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

namespace FlinkNet.Tests.Runtime.Checkpoint;

/// <summary>Creates handles for tests that don't read their state.</summary>
internal static class StateHandleDummyUtil
{
    /// <summary>Creates a new test <see cref="OperatorStreamStateHandle"/> with a given number of randomly
    /// created named states.</summary>
    public static IOperatorStateHandle CreateNewOperatorStateHandle(int numNamedStates, Random random)
    {
        var operatorStateMetaData = new Dictionary<string, OperatorStateMetaInfo>(numNamedStates);
        long off = 0;
        for (int i = 0; i < numNamedStates; ++i)
        {
            long[] offsets = [off++, off++, off++, off++];
            operatorStateMetaData.Add(
                Guid.NewGuid().ToString(),
                new OperatorStateMetaInfo(offsets, OperatorStateMode.SplitDistribute));
        }
        return new OperatorStreamStateHandle(
            operatorStateMetaData, CreateStreamStateHandle(numNamedStates, random));
    }

    private static ByteStreamStateHandle CreateStreamStateHandle(int numNamedStates, Random random)
    {
        byte[] streamData = new byte[numNamedStates * 4];
        random.NextBytes(streamData);
        return new ByteStreamStateHandle(Guid.NewGuid().ToString(), streamData);
    }

    /// <summary>Creates a new test <see cref="IKeyedStateHandle"/> for the given key-group.</summary>
    public static IKeyedStateHandle CreateNewKeyedStateHandle(KeyGroupRange keyGroupRange) =>
        new DummyKeyedStateHandle(keyGroupRange);

    /// <summary>Creates a deep copy of the given <see cref="OperatorStreamStateHandle"/>.</summary>
    public static IOperatorStateHandle DeepDummyCopy(IOperatorStateHandle original)
    {
        var stateHandle = (ByteStreamStateHandle)original.DelegateStateHandle;
        return new OperatorStreamStateHandle(
            original.StateNameToPartitionOffsets.ToDictionary(
                entry => entry.Key,
                entry => new OperatorStateMetaInfo(entry.Value.Offsets, entry.Value.DistributionMode)),
            new ByteStreamStateHandle(stateHandle.HandleName, [.. stateHandle.Data]));
    }

    /// <summary>Creates deep copy of the given <see cref="IKeyedStateHandle"/>.</summary>
    public static IKeyedStateHandle DeepDummyCopy(IKeyedStateHandle original) =>
        new DummyKeyedStateHandle(
            new KeyGroupRange(original.KeyGroupRange.StartKeyGroup, original.KeyGroupRange.EndKeyGroup));

    public static IKeyedStateHandle CreateKeyedStateHandleFromSeed(int seed) =>
        CreateNewKeyedStateHandle(KeyGroupRange.Of(seed * 4, (seed * 4) + 3));

    /// <summary>KeyedStateHandle that only holds a key-group information.</summary>
    private sealed class DummyKeyedStateHandle(KeyGroupRange keyGroupRange) : IKeyedStateHandle
    {
        public KeyGroupRange KeyGroupRange => keyGroupRange;

        public IKeyedStateHandle GetIntersection(KeyGroupRange other) =>
            new DummyKeyedStateHandle(keyGroupRange.GetIntersection(other));

        public StateHandleID StateHandleId { get; } = StateHandleID.RandomStateHandleId();

        public void DiscardState()
        {
        }

        public long StateSize => 0;

        public long CheckpointedSize => StateSize;
    }
}
