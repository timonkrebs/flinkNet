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
using FlinkNet.Core.Memory;
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.State.Heap;
using Xunit;

namespace FlinkNet.Tests.Runtime.State.Heap;

/// <summary>Tests for <see cref="HeapKeyValueStateIterator"/>. Not in Java.</summary>
public class HeapKeyValueStateIteratorTest
{
    private const int NumberOfKeyGroups = 4;

    private readonly InternalKeyContextImpl<int> _keyContext =
        new(KeyGroupRange.Of(0, NumberOfKeyGroups - 1), NumberOfKeyGroups);

    private static int KeyGroup(int key) => KeyGroupRangeAssignment.AssignToKeyGroup(key, NumberOfKeyGroups);

    /// <summary>Returns the smallest keys of a key group.</summary>
    private static int[] Keys(int keyGroup, int count) =>
        [.. Enumerable.Range(0, int.MaxValue).Where(key => KeyGroup(key) == keyGroup).Take(count)];

    private IStateSnapshot NewSnapshot(params int[] keys)
    {
        var table = new CopyOnWriteStateTable<int, VoidNamespace, int>(
            _keyContext,
            new RegisteredKeyValueStateBackendMetaInfo<VoidNamespace, int>(
                StateDescriptor.StateType.Value,
                "test",
                VoidNamespaceSerializer.Instance,
                IntSerializer.Instance),
            IntSerializer.Instance);
        foreach (int key in keys)
        {
            _keyContext.SetCurrentKey(key);
            _keyContext.SetCurrentKeyGroupIndex(KeyGroup(key));
            table.Put(VoidNamespace.Instance, -key);
        }

        return table.StateSnapshot();
    }

    /// <summary>The iterator goes through the key groups, and within them through the states. It tells when a
    /// new one begins, also if some are empty.</summary>
    [Fact]
    public void TestOrder()
    {
        int[] keys1 = Keys(1, 3);
        int[] keys3 = Keys(3, 2);
        using var iterator = new HeapKeyValueStateIterator(
            KeyGroupRange.Of(0, NumberOfKeyGroups - 1),
            NumberOfKeyGroups,
            [
                NewSnapshot(keys1[0], keys1[1]),
                NewSnapshot(),
                NewSnapshot(keys1[2], keys3[0]),
                NewSnapshot(keys3[1]),
            ]);

        var entries = new List<(int KeyGroup, int StateId, bool NewKeyGroup, bool NewState, int Key)>();
        for (; iterator.IsValid; iterator.Next())
        {
            var key = new DataInputDeserializer(iterator.Key);
            Assert.Equal(iterator.KeyGroup, key.ReadByte());
            int userKey = key.ReadInt();
            Assert.Equal(-userKey, new DataInputDeserializer(iterator.Value).ReadInt());
            entries.Add((
                iterator.KeyGroup,
                iterator.KvStateId,
                iterator.IsNewKeyGroup,
                iterator.IsNewKeyValueState,
                userKey));
        }

        Assert.Equal(
            [
                (1, 0, true, true),
                (1, 0, false, false),
                (1, 2, false, true),
                (3, 2, true, true), // the same state, but in another key group
                (3, 3, false, true),
            ],
            entries.Select(entry => (entry.KeyGroup, entry.StateId, entry.NewKeyGroup, entry.NewState)));
        Assert.Equal(keys1[..2].Order(), entries.Take(2).Select(entry => entry.Key).Order());
        Assert.Equal([keys1[2], keys3[0], keys3[1]], entries.Skip(2).Select(entry => entry.Key));
        Assert.False(iterator.IsNewKeyGroup);
        Assert.False(iterator.IsNewKeyValueState);
    }

    [Fact]
    public void TestEmpty()
    {
        using var iterator = new HeapKeyValueStateIterator(
            KeyGroupRange.Of(0, NumberOfKeyGroups - 1), NumberOfKeyGroups, [NewSnapshot(), NewSnapshot()]);
        Assert.False(iterator.IsValid);
        Assert.False(iterator.IsNewKeyGroup);
        Assert.False(iterator.IsNewKeyValueState);
    }
}
