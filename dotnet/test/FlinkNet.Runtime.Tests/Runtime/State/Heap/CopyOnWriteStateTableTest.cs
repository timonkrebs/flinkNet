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
using FlinkNet.Tests.TestUtils.StateMigration;
using Xunit;

namespace FlinkNet.Tests.Runtime.State.Heap;

/// <summary>Test for <see cref="CopyOnWriteStateTable{TKey, TNamespace, TState}"/>.</summary>
public class CopyOnWriteStateTableTest
{
    /// <summary>This tests that Whether serializers are consistent between
    /// <see cref="StateTable{TKey, TNamespace, TState}"/> and
    /// <see cref="StateMap{TKey, TNamespace, TState}"/>.</summary>
    [Fact]
    public void TestSerializerAfterMetaInfoChanged()
    {
        var originalMetaInfo = new RegisteredKeyValueStateBackendMetaInfo<int, TestType>(
            StateDescriptor.StateType.Value,
            "test",
            IntSerializer.Instance,
            new TestType.V1TestTypeSerializer());
        var mockKeyContext = new InternalKeyContextImpl<int>(KeyGroupRange.Of(0, 9), 10);
        var table =
            new CopyOnWriteStateTable<int, int, TestType>(
                mockKeyContext, originalMetaInfo, IntSerializer.Instance);

        table.MetaInfo = new RegisteredKeyValueStateBackendMetaInfo<int, TestType>(
            StateDescriptor.StateType.Value,
            "test",
            IntSerializer.Instance,
            new TestType.V2TestTypeSerializer());
        Assert.Equal(10, table.State.Count);
        Assert.IsType<TestType.V2TestTypeSerializer>(table.StateSerializer);
        Assert.All(table.State, stateMap => Assert.Same(
            table.StateSerializer, ((CopyOnWriteStateMap<int, int, TestType>)stateMap).StateSerializer));
    }

    /// <summary>This tests that serializers used for snapshots are duplicates of the ones used in processing
    /// to avoid race conditions in stateful serializers.</summary>
    [Fact]
    public void TestSerializerDuplicationInSnapshot()
    {
        var namespaceSerializer = new TestDuplicateSerializer();
        var stateSerializer = new TestDuplicateSerializer();
        var keySerializer = new TestDuplicateSerializer();
        CopyOnWriteStateTable<int, int, int> table = CreateTable(
            namespaceSerializer, stateSerializer, keySerializer);
        CopyOnWriteStateTableSnapshot<int, int, int> snapshot = table.StateSnapshot();

        namespaceSerializer.Disable();
        keySerializer.Disable();
        stateSerializer.Disable();

        var output = new DataOutputSerializer(1024);
        snapshot.GetKeyGroupWriter().WriteStateInKeyGroup(output, 0);
        Assert.Equal(4 + (3 * 12), output.Length);
    }

    private static CopyOnWriteStateTable<int, int, int> CreateTable(
        TestDuplicateSerializer namespaceSerializer,
        TestDuplicateSerializer stateSerializer,
        TestDuplicateSerializer keySerializer)
    {
        var metaInfo = new RegisteredKeyValueStateBackendMetaInfo<int, int>(
            StateDescriptor.StateType.Value, "test", namespaceSerializer, stateSerializer);
        var keyContext = new InternalKeyContextImpl<int>(KeyGroupRange.Of(0, 0), 1);
        var table = new CopyOnWriteStateTable<int, int, int>(keyContext, metaInfo, keySerializer);
        for (int i = 0; i < 3; i++)
        {
            SetCurrentKeyAndKeyGroup(keyContext, i);
            table.Put(i / 2, i);
        }
        return table;
    }

    /// <summary>Not in Java: errors that are more helpful than those of the maps.</summary>
    [Fact]
    public void TestInvalidAccess()
    {
        var keyContext = new InternalKeyContextImpl<string>(KeyGroupRange.Of(3, 5), 10);
        var table = new CopyOnWriteStateTable<string, string, int>(
            keyContext,
            new RegisteredKeyValueStateBackendMetaInfo<string, int>(
                StateDescriptor.StateType.Value, "test", StringSerializer.Instance, IntSerializer.Instance),
            StringSerializer.Instance);

        var exception = Assert.Throws<InvalidOperationException>(() => table.Put("ns", 1));
        Assert.Equal(
            "No key set. This method should not be called outside of a keyed context.", exception.Message);

        keyContext.SetCurrentKey("key");
        keyContext.SetCurrentKeyGroupIndex(3);
        Assert.Throws<ArgumentNullException>(() => table.Put(null!, 1));
        Assert.Throws<ArgumentNullException>(() => table.TryGetValue(null!, out _));
        Assert.True(table.IsEmpty);
        table.Put("ns", 1);
        Assert.False(table.IsEmpty);
        Assert.Equal(1, table.GetMapForKeyGroup(3).Get("key", "ns"));
        Assert.Equal(3, table.KeyGroupOffset);

        foreach (int keyGroup in new[] { 2, 6 })
        {
            Assert.Throws<ArgumentException>(() => table.GetMapForKeyGroup(keyGroup));
            Assert.Throws<ArgumentException>(() => keyContext.SetCurrentKeyGroupIndex(keyGroup));
        }

        // the format of an entry did not change since the first version that can be read
        Assert.Throws<ArgumentException>(() => table.KeyGroupReader(1));
        Assert.Throws<ArgumentException>(() => table.KeyGroupReader(7));
        Assert.NotNull(table.KeyGroupReader(2));
        Assert.NotNull(table.KeyGroupReader(6));
    }

    /// <summary>This tests that resource can be released for a successful snapshot.</summary>
    [Fact]
    public void TestReleaseForSuccessfulSnapshot()
    {
        const int numberOfKeyGroups = 10;
        CopyOnWriteStateTable<int, int, float> table = CreateStateTableForSnapshotRelease(numberOfKeyGroups);

        var output = new DataOutputSerializer(1024);
        CopyOnWriteStateTableSnapshot<int, int, float> snapshot = table.StateSnapshot();
        for (int group = 0; group < numberOfKeyGroups; group++)
        {
            Assert.False(IsResourceReleasedForKeyGroup(table, group));
            snapshot.WriteStateInKeyGroup(output, group);
            // resource used by one key group should be released after the snapshot is successful
            Assert.True(IsResourceReleasedForKeyGroup(table, group));
        }
        snapshot.Release();
        Assert.All(Enumerable.Range(0, numberOfKeyGroups), group =>
            Assert.True(IsResourceReleasedForKeyGroup(table, group)));
    }

    /// <summary>This tests that resource can be released for a failed snapshot.</summary>
    [Fact]
    public void TestReleaseForFailedSnapshot()
    {
        const int numberOfKeyGroups = 10;
        CopyOnWriteStateTable<int, int, float> table = CreateStateTableForSnapshotRelease(numberOfKeyGroups);

        var output = new DataOutputSerializer(1024);
        CopyOnWriteStateTableSnapshot<int, int, float> snapshot = table.StateSnapshot();
        // only snapshot part of key groups to simulate a failed snapshot
        for (int group = 0; group < numberOfKeyGroups / 2; group++)
        {
            snapshot.WriteStateInKeyGroup(output, group);
            Assert.True(IsResourceReleasedForKeyGroup(table, group));
        }
        for (int group = numberOfKeyGroups / 2; group < numberOfKeyGroups; group++)
        {
            Assert.False(IsResourceReleasedForKeyGroup(table, group));
        }
        snapshot.Release();
        Assert.All(Enumerable.Range(0, numberOfKeyGroups), group =>
            Assert.True(IsResourceReleasedForKeyGroup(table, group)));
    }

    private static CopyOnWriteStateTable<int, int, float> CreateStateTableForSnapshotRelease(
        int numberOfKeyGroups)
    {
        var metaInfo = new RegisteredKeyValueStateBackendMetaInfo<int, float>(
            StateDescriptor.StateType.Value, "test", IntSerializer.Instance, FloatSerializer.Instance);
        var keyContext =
            new InternalKeyContextImpl<int>(KeyGroupRange.Of(0, numberOfKeyGroups - 1), numberOfKeyGroups);
        var table = new CopyOnWriteStateTable<int, int, float>(keyContext, metaInfo, IntSerializer.Instance);

        for (int i = 0; i < 1000; i++)
        {
            SetCurrentKeyAndKeyGroup(keyContext, i);
            table.Put(Random.Shared.Next(), Random.Shared.NextSingle());
        }
        return table;
    }

    private static void SetCurrentKeyAndKeyGroup(InternalKeyContextImpl<int> keyContext, int key)
    {
        keyContext.SetCurrentKey(key);
        keyContext.SetCurrentKeyGroupIndex(
            KeyGroupRangeAssignment.AssignToKeyGroup(key, keyContext.NumberOfKeyGroups));
    }

    private static bool IsResourceReleasedForKeyGroup(
        CopyOnWriteStateTable<int, int, float> table, int keyGroup) =>
        ((CopyOnWriteStateMap<int, int, float>)table.GetMapForKeyGroup(keyGroup)).SnapshotVersions.Count == 0;
}
