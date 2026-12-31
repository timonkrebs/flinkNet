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

using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Api.TypeUtils.Runtime;
using FlinkNet.Runtime.Metrics.Groups;
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.State.Heap;
using FlinkNet.Runtime.State.Memory;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Api.Watermarks;
using FlinkNet.Streaming.Runtime.Tasks;
using FlinkNet.Tests.Streaming.Runtime.Tasks;
using FlinkNet.Tests.TestUtils.StateMigration;
using FlinkNet.Util;
using Xunit;
using static FlinkNet.Tests.TestUtils.StateMigration.TestType;

namespace FlinkNet.Tests.Streaming.Api.Operators;

/// <summary>Tests for <see cref="InternalTimeServiceManagerImpl"/>. Only the first one is from
/// Java.</summary>
public class InternalTimeServiceManagerImplTest
{
    private const int MaxParallelism = 8;

    private readonly TestKeyContext<string> _keyContext = new();

    private readonly RecordingTriggerable<string, VoidNamespace> _triggerable = new();

    /// <summary>This test fixes some constants, because changing them can harm backwards
    /// compatibility.</summary>
    [Fact]
    public void FixConstants()
    {
        const string expectedTimerStatePrefix = "_timer_state";
        Assert.Equal(expectedTimerStatePrefix, InternalTimeServiceManagerImpl.TimerStatePrefix);
        Assert.Equal(
            expectedTimerStatePrefix + "/processing_", InternalTimeServiceManagerImpl.ProcessingTimerPrefix);
        Assert.Equal(expectedTimerStatePrefix + "/event_", InternalTimeServiceManagerImpl.EventTimerPrefix);
    }

    [Fact]
    public void AServiceIsOnlyCreatedOnce()
    {
        InternalTimeServiceManagerImpl<string> manager = CreateManager();

        IInternalTimerService<VoidNamespace> service = GetTimerService(manager, "a");

        Assert.Same(service, GetTimerService(manager, "a"));
        Assert.NotSame(service, GetTimerService(manager, "b"));
        Assert.Equal(["a", "b"], manager.RegisteredTimerServices.Keys);
    }

    [Fact]
    public void AllServicesGetTheWatermark()
    {
        InternalTimeServiceManagerImpl<string> manager = CreateManager();
        RegisterTimers(manager, "a", 1, 2);
        RegisterTimers(manager, "b", 3);
        Assert.Equal(3, manager.NumEventTimeTimers());
        Assert.Equal(3, manager.NumProcessingTimeTimers());

        manager.AdvanceWatermark(new Watermark(1));
        Assert.Equal([1L], _triggerable.EventTimeTimers.Select(timer => timer.Timestamp));

        // The first timer of the first service stops it, so the other service does not get the watermark.
        Assert.False(manager.TryAdvanceWatermark(new Watermark(3), () => true));
        Assert.Equal([1L, 2L], _triggerable.EventTimeTimers.Select(timer => timer.Timestamp));
        Assert.Equal(1, GetTimerService(manager, "b").CurrentWatermark());

        Assert.False(manager.TryAdvanceWatermark(new Watermark(3), () => true));
        Assert.True(manager.TryAdvanceWatermark(new Watermark(3), () => true));
        Assert.Equal([1L, 2L, 3L], _triggerable.EventTimeTimers.Select(timer => timer.Timestamp));
        Assert.Equal(3, GetTimerService(manager, "b").CurrentWatermark());
    }

    /// <summary>Two instances of an operator read what three instances have written.</summary>
    [Fact]
    public void TimersAreRestoredFromRawKeyedState()
    {
        string[] keys = Enumerable.Range(0, 100).Select(i => "key " + i).ToArray();
        var handles = new List<KeyGroupsStateHandle>();
        for (int subtask = 0; subtask < 3; subtask++)
        {
            KeyGroupRange range =
                KeyGroupRangeAssignment.ComputeKeyGroupRangeForOperatorIndex(MaxParallelism, 3, subtask);
            InternalTimeServiceManagerImpl<string> manager = CreateManager(range);
            foreach (string key in keys.Where(key => range.Contains(GetKeyGroup(key))))
            {
                _keyContext.SetCurrentKey(key);
                RegisterTimers(manager, "a", 1, key.Length);
                RegisterTimers(manager, "b", 3);
            }
            handles.Add(Snapshot(manager, range)!);
        }

        var restoredTimers = new List<(string Service, string Key, long Timestamp)>();
        for (int subtask = 0; subtask < 2; subtask++)
        {
            KeyGroupRange range =
                KeyGroupRangeAssignment.ComputeKeyGroupRangeForOperatorIndex(MaxParallelism, 2, subtask);
            InternalTimeServiceManagerImpl<string> manager = CreateManager(range, GetStreams(handles, range));
            Assert.Equal(["a", "b"], manager.RegisteredTimerServices.Keys);
            Assert.Equal(manager.NumEventTimeTimers(), manager.NumProcessingTimeTimers());
            foreach (string name in manager.RegisteredTimerServices.Keys)
            {
                GetTimerService(manager, name).ForEachEventTimeTimer((_, timestamp) =>
                {
                    Assert.Contains(GetKeyGroup(_keyContext.CurrentKey!), range);
                    restoredTimers.Add((name, _keyContext.CurrentKey!, timestamp));
                });
            }
        }

        IEnumerable<(string, string, long)> expected = keys.SelectMany(key =>
            new[] { ("a", key, 1L), ("a", key, key.Length), ("b", key, 3L) });
        Assert.Equal(expected.Order(), restoredTimers.Order());
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void AKeyGroupHasToBelongToTheOperator(bool hasTimers)
    {
        InternalTimeServiceManagerImpl<string> manager = CreateManager();
        if (hasTimers)
        {
            RegisterTimers(manager, "a", 1);
        }
        KeyGroupsStateHandle handle = Snapshot(manager, KeyGroupRange.Of(0, MaxParallelism - 1))!;

        ArgumentException e = Assert.Throws<ArgumentException>(() => CreateManager(
            KeyGroupRange.Of(0, 3), GetStreams([handle], KeyGroupRange.Of(0, MaxParallelism - 1))));
        Assert.Equal("Key Group 4 does not belong to the local range.", e.Message);
    }

    [Fact]
    public void SerializersHaveToFitToTheRestoredTimers()
    {
        InternalTimeServiceManagerImpl<string> manager = CreateManager();
        RegisterTimers(manager, "a", 1);
        KeyGroupRange range = KeyGroupRange.Of(0, MaxParallelism - 1);
        KeyGroupsStateHandle handle = Snapshot(manager, range)!;

        // The namespaces have another type.
        InternalTimeServiceManagerImpl<string> restored = CreateManager(range, GetStreams([handle], range));
        var triggerable = new RecordingTriggerable<string, int>();
        InvalidOperationException e = Assert.Throws<InvalidOperationException>(() =>
            restored.GetInternalTimerService(
                "a", StringSerializer.Instance, IntSerializer.Instance, triggerable));
        Assert.Contains("new namespace serializer that requires migration or is incompatible", e.Message);

        // The keys have another type.
        e = Assert.Throws<InvalidOperationException>(() => InternalTimeServiceManagerImpl.Create(
            UnregisteredMetricGroups.CreateUnregisteredTaskMetricGroup().IOMetricGroup,
            new HeapPriorityQueueSetFactory(range, MaxParallelism, 128),
            range,
            new TestKeyContext<int>(),
            new TestProcessingTimeService(),
            GetStreams([handle], range),
            IStreamTaskCancellationContext.AlwaysRunning()));
        Assert.Contains("new key serializer that requires migration or is incompatible", e.Message);

        // After the start, this is a mistake of the operator.
        GetTimerService(restored, "a");
        Assert.Throws<ArgumentException>(() => restored.GetInternalTimerService(
            "a", StringSerializer.Instance, IntSerializer.Instance, triggerable));
    }

    [Fact]
    public void TimersNeedKeyedState()
    {
        ArgumentNullException e = Assert.Throws<ArgumentNullException>(() => CreateManager()
            .GetInternalTimerService("a", null!, VoidNamespaceSerializer.Instance, _triggerable));
        Assert.StartsWith("Timers can only be used on keyed operators.", e.Message);
    }

    /// <summary>The state of timers can't be migrated, so its format has to stay the same.</summary>
    [Fact]
    public void SerializersOfTheSameTypeHaveToReadTheRestoredTimers()
    {
        KeyGroupRange range = GetKeyGroupRangeOfTestKey();
        List<KeyGroupsStateHandle> handles = [SnapshotTimerWithNamespace(new V1TestTypeSerializer(), range)];

        foreach (TypeSerializer<TestType> serializer in new TypeSerializer<TestType>[]
            { new V2TestTypeSerializer(), new IncompatibleTestTypeSerializer() })
        {
            InternalTimeServiceManagerImpl<string> manager =
                CreateManager(range, GetStreams(handles, range));
            var e = Assert.Throws<InvalidOperationException>(() => manager.GetInternalTimerService(
                "a", StringSerializer.Instance, serializer, new RecordingTriggerable<string, TestType>()));
            Assert.Contains("new namespace serializer that requires migration or is incompatible", e.Message);
        }

        var exception = Assert.Throws<InvalidOperationException>(() => CreateManager(
                range, GetStreams(handles, range))
            .GetInternalTimerService(
                "a",
                NullableSerializer.Wrap(StringSerializer.Instance, false),
                new V1TestTypeSerializer(),
                new RecordingTriggerable<string, TestType>()));
        Assert.Contains("new key serializer that requires migration or is incompatible", exception.Message);
    }

    /// <summary>A new serializer that has to be adapted to the written format is replaced.</summary>
    [Fact]
    public void ReconfiguredSerializersAreUsed()
    {
        KeyGroupRange range = GetKeyGroupRangeOfTestKey();
        KeyGroupsStateHandle handle = SnapshotTimerWithNamespace(new V1TestTypeSerializer(), range);
        InternalTimeServiceManagerImpl<string> manager = CreateManager(range, GetStreams([handle], range));
        manager.GetInternalTimerService(
            "a",
            StringSerializer.Instance,
            new ReconfigurationRequiringTestTypeSerializer(),
            new RecordingTriggerable<string, TestType>());

        handle = Snapshot(manager, range)!;

        manager = CreateManager(range, GetStreams([handle], range));
        var triggerable = new RecordingTriggerable<string, TestType>();
        manager.GetInternalTimerService(
            "a", StringSerializer.Instance, new V1TestTypeSerializer(), triggerable);
        manager.AdvanceWatermark(new Watermark(5));
        IInternalTimer<string, TestType> timer = Assert.Single(triggerable.EventTimeTimers);
        Assert.Equal(("key", 5L), (timer.Key, timer.Timestamp));
        Assert.Equal(new TestType("namespace", 7), timer.Namespace);
    }

    [Fact]
    public void AllKeyGroupsNeedTheSameSerializers()
    {
        TypeSerializer<string> strings = StringSerializer.Instance;
        TypeSerializer<string> nullableStrings = NullableSerializer.Wrap(strings, false);

        AssertFailure(nullableStrings, strings, "key");
        AssertFailure(strings, nullableStrings, "namespace");

        void AssertFailure(
            TypeSerializer<string> otherKeySerializer,
            TypeSerializer<string> otherNamespaceSerializer,
            string kind)
        {
            List<KeyGroupsStateHandle> handles =
            [
                SnapshotService(KeyGroupRange.Of(0, 3), strings, strings),
                SnapshotService(KeyGroupRange.Of(4, 7), otherKeySerializer, otherNamespaceSerializer),
            ];
            KeyGroupRange range = KeyGroupRange.Of(0, MaxParallelism - 1);

            var e = Assert.Throws<ArgumentException>(() => CreateManager(range, GetStreams(handles, range)));

            Assert.Equal(
                $"Tried to restore timers for the same service with different {kind} serializers.",
                e.Message);
        }

        KeyGroupsStateHandle SnapshotService(
            KeyGroupRange range,
            TypeSerializer<string> keySerializer,
            TypeSerializer<string> namespaceSerializer)
        {
            InternalTimeServiceManagerImpl<string> manager = CreateManager(range);
            manager.GetInternalTimerService(
                "a", keySerializer, namespaceSerializer, new RecordingTriggerable<string, string>());
            return Snapshot(manager, range)!;
        }
    }

    [Fact]
    public void AFailedSnapshotNamesTheOperator()
    {
        InternalTimeServiceManagerImpl<string> manager = CreateManager();
        RegisterTimers(manager, "a", 1);
        var output = new KeyedStateCheckpointOutputStream(
            new MemCheckpointStreamFactory.MemoryCheckpointOutputStream(1024),
            KeyGroupRange.Of(0, MaxParallelism - 1));
        output.StartNewKeyGroup(3);

        FlinkException e =
            Assert.Throws<FlinkException>(() => manager.SnapshotToRawKeyedState(output, "my operator"));

        Assert.Equal("Could not write timer service of my operator to checkpoint state stream.", e.Message);
        Assert.Equal("Key group 3 already registered!", e.InnerException!.Message);
    }

    // ------------------------------------------------------------------------

    private static int GetKeyGroup(string key) =>
        KeyGroupRangeAssignment.AssignToKeyGroup(key, MaxParallelism);

    /// <summary>Returns the key group of "key". The serializers of <see cref="TestType"/> are never equal, so
    /// timers with such namespaces can only be restored from one key group.</summary>
    private static KeyGroupRange GetKeyGroupRangeOfTestKey() =>
        KeyGroupRange.Of(GetKeyGroup("key"), GetKeyGroup("key"));

    private KeyGroupsStateHandle SnapshotTimerWithNamespace(
        TypeSerializer<TestType> namespaceSerializer, KeyGroupRange range)
    {
        InternalTimeServiceManagerImpl<string> manager = CreateManager(range);
        _keyContext.SetCurrentKey("key");
        manager.GetInternalTimerService(
                "a",
                StringSerializer.Instance,
                namespaceSerializer,
                new RecordingTriggerable<string, TestType>())
            .RegisterEventTimeTimer(new TestType("namespace", 7), 5);
        return Snapshot(manager, range)!;
    }

    private InternalTimeServiceManagerImpl<string> CreateManager(
        KeyGroupRange? range = null, IEnumerable<KeyGroupStatePartitionStreamProvider>? rawKeyedStates = null)
    {
        range ??= KeyGroupRange.Of(0, MaxParallelism - 1);
        return InternalTimeServiceManagerImpl.Create(
            UnregisteredMetricGroups.CreateUnregisteredTaskMetricGroup().IOMetricGroup,
            new HeapPriorityQueueSetFactory(range, MaxParallelism, 128),
            range,
            _keyContext,
            new TestProcessingTimeService(),
            rawKeyedStates ?? [],
            IStreamTaskCancellationContext.AlwaysRunning());
    }

    private IInternalTimerService<VoidNamespace> GetTimerService(
        InternalTimeServiceManagerImpl<string> manager, string name) =>
        manager.GetInternalTimerService(
            name, StringSerializer.Instance, VoidNamespaceSerializer.Instance, _triggerable);

    /// <summary>Registers timers for the current key.</summary>
    private void RegisterTimers(
        InternalTimeServiceManagerImpl<string> manager, string name, params long[] timestamps)
    {
        if (!_keyContext.HasCurrentKey)
        {
            _keyContext.SetCurrentKey("key");
        }
        foreach (long timestamp in timestamps)
        {
            GetTimerService(manager, name).RegisterEventTimeTimer(VoidNamespace.Instance, timestamp);
            GetTimerService(manager, name).RegisterProcessingTimeTimer(VoidNamespace.Instance, timestamp);
        }
    }

    private static KeyGroupsStateHandle? Snapshot(
        InternalTimeServiceManagerImpl<string> manager, KeyGroupRange range)
    {
        var output = new KeyedStateCheckpointOutputStream(
            new MemCheckpointStreamFactory.MemoryCheckpointOutputStream(1 << 20), range);
        manager.SnapshotToRawKeyedState(output, "test");
        return output.CloseAndGetHandle();
    }

    private static IEnumerable<KeyGroupStatePartitionStreamProvider> GetStreams(
        List<KeyGroupsStateHandle> handles, KeyGroupRange range) =>
        from handle in handles
        from keyGroup in handle.KeyGroupRange
        where range.Contains(keyGroup)
        select OpenStream(handle, keyGroup);

    private static KeyGroupStatePartitionStreamProvider OpenStream(KeyGroupsStateHandle handle, int keyGroup)
    {
        Stream stream = handle.OpenInputStream();
        stream.Seek(handle.GetOffsetForKeyGroup(keyGroup), SeekOrigin.Begin);
        return new KeyGroupStatePartitionStreamProvider(stream, keyGroup);
    }
}
