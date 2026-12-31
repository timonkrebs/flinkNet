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
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Core.Memory;
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.State.Metainfo;
using Xunit;

namespace FlinkNet.Tests.Runtime.State;

public class SerializationProxiesTest
{
    [Fact]
    public void TestKeyedBackendSerializationProxyRoundtrip()
    {
        StateMetaInfoSnapshot[] stateMetaInfoList =
        [
            NewKeyedStateMetaInfo("a").Snapshot(),
            NewKeyedStateMetaInfo("b").Snapshot(),
            NewKeyedStateMetaInfo("c").Snapshot(),
        ];
        var output = new DataOutputSerializer(64);
        new KeyedBackendSerializationProxy(
            IntSerializer.Instance.SnapshotConfiguration(),
            stateMetaInfoList,
            compression: true).Write(output);

        var serializationProxy = new KeyedBackendSerializationProxy();
        serializationProxy.Read(new DataInputDeserializer(output.GetCopyOfBuffer()));
        Assert.True(serializationProxy.IsUsingKeyGroupCompression);
        Assert.IsType(
            IntSerializer.Instance.SnapshotConfiguration().GetType(),
            serializationProxy.KeySerializerSnapshot);
        AssertEqual(stateMetaInfoList, serializationProxy.StateMetaInfoSnapshots);
    }

    [Fact]
    public void TestKeyedStateMetaInfoSerialization()
    {
        StateMetaInfoSnapshot metaInfo = NewKeyedStateMetaInfo("test").Snapshot();
        StateMetaInfoSnapshot restored = WriteAndRead(metaInfo);
        AssertEqual([metaInfo], [restored]);

        var restoredMetaInfo = Assert.IsType<RegisteredKeyValueStateBackendMetaInfo<long, double>>(
            RegisteredStateMetaInfoBase.FromMetaInfoSnapshot(restored));
        Assert.Equal("test", restoredMetaInfo.Name);
        Assert.Equal(StateDescriptor.StateType.Value, restoredMetaInfo.StateType);
        Assert.Equal(LongSerializer.Instance, restoredMetaInfo.NamespaceSerializer);
        Assert.Equal(DoubleSerializer.Instance, restoredMetaInfo.StateSerializer);
    }

    private static RegisteredKeyValueStateBackendMetaInfo<long, double> NewKeyedStateMetaInfo(string name) =>
        new(StateDescriptor.StateType.Value, name, LongSerializer.Instance, DoubleSerializer.Instance);

    [Fact]
    public void TestOperatorBackendSerializationProxyRoundtrip()
    {
        TypeSerializer<double> stateSerializer = DoubleSerializer.Instance;
        StateMetaInfoSnapshot[] stateMetaInfoSnapshots =
        [
            new RegisteredOperatorStateBackendMetaInfo<double>(
                "a", stateSerializer, OperatorStateMode.SplitDistribute).Snapshot(),
            new RegisteredOperatorStateBackendMetaInfo<double>(
                "b", stateSerializer, OperatorStateMode.SplitDistribute).Snapshot(),
            new RegisteredOperatorStateBackendMetaInfo<double>(
                "c", stateSerializer, OperatorStateMode.Union).Snapshot(),
        ];
        StateMetaInfoSnapshot[] broadcastStateMetaInfoSnapshots =
        [
            new RegisteredBroadcastStateBackendMetaInfo<double, string>(
                "d",
                OperatorStateMode.Broadcast,
                DoubleSerializer.Instance,
                StringSerializer.Instance).Snapshot(),
            new RegisteredBroadcastStateBackendMetaInfo<string, double>(
                "e",
                OperatorStateMode.Broadcast,
                StringSerializer.Instance,
                DoubleSerializer.Instance).Snapshot(),
        ];

        var output = new DataOutputSerializer(64);
        new OperatorBackendSerializationProxy(
            stateMetaInfoSnapshots, broadcastStateMetaInfoSnapshots, compression: true).Write(output);

        var serializationProxy = new OperatorBackendSerializationProxy();
        serializationProxy.Read(new DataInputDeserializer(output.GetCopyOfBuffer()));
        Assert.True(serializationProxy.IsUsingStateCompression);
        AssertEqual(stateMetaInfoSnapshots, serializationProxy.OperatorStateMetaInfoSnapshots);
        AssertEqual(broadcastStateMetaInfoSnapshots, serializationProxy.BroadcastStateMetaInfoSnapshots);
    }

    [Fact]
    public void TestOperatorStateMetaInfoSerialization()
    {
        StateMetaInfoSnapshot snapshot = new RegisteredOperatorStateBackendMetaInfo<double>(
            "test", DoubleSerializer.Instance, OperatorStateMode.Union).Snapshot();

        var restoredMetaInfo = Assert.IsType<RegisteredOperatorStateBackendMetaInfo<double>>(
            RegisteredStateMetaInfoBase.FromMetaInfoSnapshot(WriteAndRead(snapshot)));
        Assert.Equal("test", restoredMetaInfo.Name);
        Assert.Equal(OperatorStateMode.Union, restoredMetaInfo.AssignmentMode);
        Assert.Equal(DoubleSerializer.Instance, restoredMetaInfo.PartitionStateSerializer);
    }

    [Fact]
    public void TestBroadcastStateMetaInfoSerialization()
    {
        StateMetaInfoSnapshot snapshot = new RegisteredBroadcastStateBackendMetaInfo<double, string>(
            "test",
            OperatorStateMode.Broadcast,
            DoubleSerializer.Instance,
            StringSerializer.Instance).Snapshot();

        var restoredMetaInfo = Assert.IsType<RegisteredBroadcastStateBackendMetaInfo<double, string>>(
            RegisteredStateMetaInfoBase.FromMetaInfoSnapshot(WriteAndRead(snapshot)));
        Assert.Equal("test", restoredMetaInfo.Name);
        Assert.Equal(OperatorStateMode.Broadcast, restoredMetaInfo.AssignmentMode);
        Assert.Equal(DoubleSerializer.Instance, restoredMetaInfo.KeySerializer);
        Assert.Equal(StringSerializer.Instance, restoredMetaInfo.ValueSerializer);
    }

    /// <summary>Not in Java: the exact format, which only differs from Java in the names of the
    /// classes.</summary>
    [Fact]
    public void TestFormatOfKeyedState()
    {
        var expected = new DataOutputSerializer(64);
        expected.WriteInt(6); // version
        expected.WriteBoolean(true); // compression
        WriteSerializer(expected, IntSerializer.Instance);
        expected.WriteShort(1); // number of states
        expected.WriteUTF("name");
        expected.WriteInt(0); // a state per key
        WriteOption(expected, "KEYED_STATE_TYPE", "VALUE");
        expected.WriteInt(2);
        expected.WriteUTF("VALUE_SERIALIZER");
        WriteSerializer(expected, DoubleSerializer.Instance);
        expected.WriteUTF("NAMESPACE_SERIALIZER");
        WriteSerializer(expected, LongSerializer.Instance);

        var actual = new DataOutputSerializer(64);
        new KeyedBackendSerializationProxy(
            IntSerializer.Instance.SnapshotConfiguration(),
            [NewKeyedStateMetaInfo("name").Snapshot()],
            compression: true).Write(actual);
        Assert.Equal(expected.GetCopyOfBuffer(), actual.GetCopyOfBuffer());
    }

    /// <summary>PORT NOTE: Java checks the order of the kinds of state, but the format contains their
    /// names.</summary>
    [Fact]
    public void TestFixTypeOrder()
    {
        string[] names = ["UNKNOWN", "VALUE", "LIST", "REDUCING", "FOLDING", "AGGREGATING", "MAP"];
        StateDescriptor.StateType[] types = Enum.GetValues<StateDescriptor.StateType>();
        StateMetaInfoSnapshot[] snapshots =
        [
            .. types.Select(type => new RegisteredKeyValueStateBackendMetaInfo<long, double>(
                type, "name", LongSerializer.Instance, DoubleSerializer.Instance).Snapshot())
        ];
        Assert.Equal(names, snapshots.Select(
            snapshot => snapshot.Options[StateMetaInfoSnapshot.CommonOptionsKeys.KeyedStateType]));
        Assert.Equal(types, snapshots.Select(
            snapshot => new RegisteredKeyValueStateBackendMetaInfo<long, double>(snapshot).StateType));
    }

    /// <summary>Not in Java: the same for the state of an operator.</summary>
    [Fact]
    public void TestFixedOperatorStateModes()
    {
        string[] names = ["SPLIT_DISTRIBUTE", "UNION", "BROADCAST"];
        OperatorStateMode[] modes = Enum.GetValues<OperatorStateMode>();
        StateMetaInfoSnapshot[] snapshots =
        [
            .. modes.Select(mode => new RegisteredOperatorStateBackendMetaInfo<double>(
                "name", DoubleSerializer.Instance, mode).Snapshot())
        ];
        const string Key = StateMetaInfoSnapshot.CommonOptionsKeys.OperatorStateDistributionMode;
        Assert.Equal(names, snapshots.Select(snapshot => snapshot.Options[Key]));
        Assert.Equal(modes, snapshots.Select(
            snapshot => new RegisteredOperatorStateBackendMetaInfo<double>(snapshot).AssignmentMode));
    }

    /// <summary>Not in Java: the exact format, which only differs from Java in the names of the
    /// classes.</summary>
    [Fact]
    public void TestFormatOfOperatorState()
    {
        var expected = new DataOutputSerializer(64);
        expected.WriteInt(6); // version
        expected.WriteBoolean(false); // compression
        expected.WriteShort(1); // number of lists
        expected.WriteUTF("list");
        expected.WriteInt(1); // a state of an operator
        WriteOption(expected, "OPERATOR_STATE_DISTRIBUTION_MODE", "SPLIT_DISTRIBUTE");
        expected.WriteInt(1);
        expected.WriteUTF("VALUE_SERIALIZER");
        WriteSerializer(expected, DoubleSerializer.Instance);
        expected.WriteShort(1); // number of broadcast states
        expected.WriteUTF("broadcast");
        expected.WriteInt(2); // broadcast state
        WriteOption(expected, "OPERATOR_STATE_DISTRIBUTION_MODE", "BROADCAST");
        expected.WriteInt(2);
        expected.WriteUTF("VALUE_SERIALIZER");
        WriteSerializer(expected, StringSerializer.Instance);
        expected.WriteUTF("KEY_SERIALIZER");
        WriteSerializer(expected, LongSerializer.Instance);

        var actual = new DataOutputSerializer(64);
        new OperatorBackendSerializationProxy(
            [
                new RegisteredOperatorStateBackendMetaInfo<double>(
                    "list", DoubleSerializer.Instance, OperatorStateMode.SplitDistribute).Snapshot(),
            ],
            [
                new RegisteredBroadcastStateBackendMetaInfo<long, string>(
                    "broadcast",
                    OperatorStateMode.Broadcast,
                    LongSerializer.Instance,
                    StringSerializer.Instance)
                    .Snapshot(),
            ],
            compression: false).Write(actual);
        Assert.Equal(expected.GetCopyOfBuffer(), actual.GetCopyOfBuffer());
    }

    private static void WriteOption(DataOutputSerializer output, string key, string value)
    {
        output.WriteInt(1); // number of options
        output.WriteUTF(key);
        output.WriteUTF(value);
    }

    private static void WriteSerializer(DataOutputSerializer output, TypeSerializer serializer)
    {
        Type snapshotType = serializer.UntypedSnapshotConfiguration().GetType();
        output.WriteInt(2); // version of the format of serializers
        output.WriteUTF($"{snapshotType.FullName}, {snapshotType.Assembly.GetName().Name}");
        output.WriteInt(3); // version of the snapshots of basic types, which have no content
    }

    /// <summary>Not in Java: files of an unknown version cannot be read.</summary>
    [Fact]
    public void TestIncompatibleVersions()
    {
        var output = new DataOutputSerializer(4);
        output.WriteInt(5);
        var exception = Assert.ThrowsAny<Exception>(() =>
            new KeyedBackendSerializationProxy().Read(new DataInputDeserializer(output.GetCopyOfBuffer())));
        Assert.Contains("Please migrate in two steps", exception.Message, StringComparison.Ordinal);

        output.Clear();
        output.WriteInt(7);
        Assert.ThrowsAny<Exception>(() =>
            new KeyedBackendSerializationProxy().Read(new DataInputDeserializer(output.GetCopyOfBuffer())));
        Assert.ThrowsAny<Exception>(() =>
            new OperatorBackendSerializationProxy().Read(
                new DataInputDeserializer(output.GetCopyOfBuffer())));
    }

    /// <summary>Not in Java: the number of states is saved as a short.</summary>
    [Fact]
    public void TestMaximumNumberOfStates()
    {
        var maximum = new StateMetaInfoSnapshot[short.MaxValue];
        var tooMany = new StateMetaInfoSnapshot[short.MaxValue + 1];
        TypeSerializerSnapshot keySerializerSnapshot = IntSerializer.Instance.SnapshotConfiguration();
        Assert.Same(
            maximum,
            new KeyedBackendSerializationProxy(keySerializerSnapshot, maximum, false).StateMetaInfoSnapshots);
        Assert.Throws<ArgumentOutOfRangeException>(
            () => new KeyedBackendSerializationProxy(keySerializerSnapshot, tooMany, false));

        var proxy = new OperatorBackendSerializationProxy(maximum, maximum, false);
        Assert.Same(maximum, proxy.OperatorStateMetaInfoSnapshots);
        Assert.Same(maximum, proxy.BroadcastStateMetaInfoSnapshots);
        Assert.Throws<ArgumentOutOfRangeException>(
            () => new OperatorBackendSerializationProxy(tooMany, [], false));
        Assert.Throws<ArgumentOutOfRangeException>(
            () => new OperatorBackendSerializationProxy([], tooMany, false));
        Assert.Throws<InvalidOperationException>(
            () => new KeyedBackendSerializationProxy().KeySerializerSnapshot);
    }

    /// <summary>Not in Java: older versions of the format of a state can't be read any more, and what is not
    /// known neither.</summary>
    [Fact]
    public void TestUnsupportedMetaInfo()
    {
        var output = new DataOutputSerializer(64);
        StateMetaInfoSnapshotReadersWriters.WriteStateMetaInfoSnapshot(
            NewKeyedStateMetaInfo("name").Snapshot(), output);
        byte[] bytes = output.GetCopyOfBuffer();
        StateMetaInfoSnapshot Read(int version) =>
            StateMetaInfoSnapshotReadersWriters.ReadStateMetaInfoSnapshot(
                new DataInputDeserializer(bytes), version);

        Assert.Equal("name", Read(7).Name);
        Assert.Equal("name", Read(6).Name);
        Assert.Throws<ArgumentException>(() => Read(8));
        var exception = Assert.Throws<NotSupportedException>(() => Read(5));
        Assert.Equal(
            "No longer supported version [5]. Please upgrade first to Flink 1.16. ", exception.Message);

        // the type follows the name
        bytes[2 + "name".Length + 3] = 4;
        exception = Assert.Throws<NotSupportedException>(() => Read(7));
        Assert.Equal("The state 'name' has the unknown type 4.", exception.Message);
    }

    /// <summary>Not in Java: older versions of the format for the state of an operator.</summary>
    [Fact]
    public void TestOlderVersionsOfOperatorState()
    {
        StateMetaInfoSnapshot list = new RegisteredOperatorStateBackendMetaInfo<double>(
            "list", DoubleSerializer.Instance, OperatorStateMode.Union).Snapshot();
        var output = new DataOutputSerializer(64);

        // like the current version, but without compression
        output.WriteInt(5);
        output.WriteShort(1);
        StateMetaInfoSnapshotReadersWriters.WriteStateMetaInfoSnapshot(list, output);
        output.WriteShort(0);
        var proxy = new OperatorBackendSerializationProxy();
        proxy.Read(new DataInputDeserializer(output.GetCopyOfBuffer()));
        AssertEqual([list], proxy.OperatorStateMetaInfoSnapshots);
        Assert.Empty(proxy.BroadcastStateMetaInfoSnapshots);
        Assert.False(proxy.IsUsingStateCompression);

        for (int version = 1; version <= 4; version++)
        {
            output.Clear();
            output.WriteInt(version);
            output.WriteShort(1);
            var exception = Assert.Throws<NotSupportedException>(
                () => new OperatorBackendSerializationProxy().Read(
                    new DataInputDeserializer(output.GetCopyOfBuffer())));
            Assert.StartsWith("No longer supported version", exception.Message);
        }
    }

    /// <summary>Not in Java: a broadcast state can't be distributed in another way.</summary>
    [Fact]
    public void TestBroadcastStateWithOtherMode()
    {
        var exception = Assert.Throws<ArgumentException>(
            () => new RegisteredBroadcastStateBackendMetaInfo<int, int>(
                "test", OperatorStateMode.Union, IntSerializer.Instance, IntSerializer.Instance));
        Assert.StartsWith("The state 'test' has the mode Union.", exception.Message);
    }

    /// <summary>Not in Java: a state is only accessed with a descriptor of the same name and kind.</summary>
    [Fact]
    public void TestCheckStateMetaInfo()
    {
        RegisteredKeyValueStateBackendMetaInfo<long, double> metaInfo = NewKeyedStateMetaInfo("name");
        metaInfo.CheckStateMetaInfo(new ValueStateDescriptor<double>("name"));
        var exception = Assert.Throws<InvalidOperationException>(
            () => metaInfo.CheckStateMetaInfo(new ValueStateDescriptor<double>("other")));
        Assert.Equal("Incompatible state names. Was [name], registered with [other].", exception.Message);
        exception = Assert.Throws<InvalidOperationException>(
            () => metaInfo.CheckStateMetaInfo(new ListStateDescriptor<double>("name")));
        Assert.Equal(
            "Incompatible key/value state types. Was [Value], registered with [List].", exception.Message);

        // state of old versions of Flink has no type
        new RegisteredKeyValueStateBackendMetaInfo<long, double>(
            StateDescriptor.StateType.Unknown, "name", LongSerializer.Instance, DoubleSerializer.Instance)
            .CheckStateMetaInfo(new ListStateDescriptor<double>("name"));
    }

    private static StateMetaInfoSnapshot WriteAndRead(StateMetaInfoSnapshot snapshot)
    {
        var output = new DataOutputSerializer(64);
        StateMetaInfoSnapshotReadersWriters.WriteStateMetaInfoSnapshot(snapshot, output);
        var input = new DataInputDeserializer(output.GetCopyOfBuffer());
        StateMetaInfoSnapshot restored = StateMetaInfoSnapshotReadersWriters.ReadStateMetaInfoSnapshot(
            input, StateMetaInfoSnapshotReadersWriters.CurrentStateMetaInfoSnapshotVersion);
        Assert.Equal(0, input.Available);
        return restored;
    }

    private static void AssertEqual(
        IReadOnlyList<StateMetaInfoSnapshot> expected, IReadOnlyList<StateMetaInfoSnapshot> actual)
    {
        Assert.Equal(expected.Count, actual.Count);
        for (int i = 0; i < expected.Count; ++i)
        {
            Assert.Equal(expected[i].Name, actual[i].Name);
            Assert.Equal(expected[i].BackendStateType, actual[i].BackendStateType);
            Assert.Equal(expected[i].Options, actual[i].Options);
            Assert.Equal(
                expected[i].SerializerSnapshots.Select(entry => (entry.Key, entry.Value.GetType())),
                actual[i].SerializerSnapshots.Select(entry => (entry.Key, entry.Value.GetType())));
        }
    }
}
