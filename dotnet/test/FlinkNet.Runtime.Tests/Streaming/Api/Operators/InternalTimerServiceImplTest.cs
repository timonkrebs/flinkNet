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
using FlinkNet.Core.Memory;
using FlinkNet.Runtime.Metrics.Groups;
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.State.Heap;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Runtime.Tasks;
using FlinkNet.Tests.Streaming.Runtime.Tasks;
using Xunit;
using IProcessingTimeCallback = FlinkNet.Api.Common.Operators.IProcessingTimeService.IProcessingTimeCallback;

namespace FlinkNet.Tests.Streaming.Api.Operators;

/// <summary>Tests for <see cref="InternalTimerServiceImpl{TKey, TNamespace}"/>.</summary>
public class InternalTimerServiceImplTest
{
    /// <summary>Start and end of the key groups, and the maximum parallelism.</summary>
    public static readonly TheoryData<int, int, int> KeyRanges = new()
    {
        { 0, short.MaxValue - 1, short.MaxValue },
        { 0, 10, short.MaxValue },
        { 0, 10, 10 },
        { 10, short.MaxValue - 1, short.MaxValue },
        { 2, 5, 100 },
        { 2, 5, 6 },
    };

    [Fact]
    public void TestKeyGroupStartIndexSetting()
    {
        const int startKeyGroupIdx = 7;
        const int endKeyGroupIdx = 21;
        var testKeyGroupList = new KeyGroupRange(startKeyGroupIdx, endKeyGroupIdx);

        InternalTimerServiceImpl<int, string> service = CreateInternalTimerService(
            UnregisteredMetricGroups.CreateUnregisteredTaskMetricGroup().IOMetricGroup,
            testKeyGroupList,
            new TestKeyContext<int>(),
            new TestProcessingTimeService(),
            CreateQueueFactory(testKeyGroupList, 100));

        Assert.Equal(startKeyGroupIdx, service.LocalKeyGroupRangeStartIdx);
    }

    [Fact]
    public void TestTimerAssignmentToKeyGroups()
    {
        const int totalNoOfTimers = 100;
        const int totalNoOfKeyGroups = 100;
        const int startKeyGroupIdx = 0;
        const int endKeyGroupIdx = totalNoOfKeyGroups - 1; // we have 0 to 99

        var expectedTimerSets = new HashSet<TimerHeapInternalTimer<int, string>>[totalNoOfKeyGroups];
        for (int i = 0; i < totalNoOfKeyGroups; i++)
        {
            expectedTimerSets[i] = [];
        }
        var keyContext = new TestKeyContext<int>();
        var keyGroupRange = new KeyGroupRange(startKeyGroupIdx, endKeyGroupIdx);

        InternalTimerServiceImpl<int, string> timerService = CreateAndStartInternalTimerService(
            new RecordingTriggerable<int, string>(),
            keyContext,
            new TestProcessingTimeService(),
            keyGroupRange,
            CreateQueueFactory(keyGroupRange, totalNoOfKeyGroups));

        for (int i = 0; i < totalNoOfTimers; i++)
        {
            // create the timer to be registered
            var timer = new TimerHeapInternalTimer<int, string>(10 + i, i, "hello_world_" + i);
            int keyGroupIdx = KeyGroupRangeAssignment.AssignToKeyGroup(timer.Key, totalNoOfKeyGroups);

            // add it in the adequate expected set of timers per keygroup
            expectedTimerSets[keyGroupIdx].Add(timer);

            // register the timer as both processing and event time one
            keyContext.SetCurrentKey(timer.Key);
            timerService.RegisterEventTimeTimer(timer.Namespace, timer.Timestamp);
            timerService.RegisterProcessingTimeTimer(timer.Namespace, timer.Timestamp);
        }

        IReadOnlyList<IReadOnlyCollection<TimerHeapInternalTimer<int, string>>> eventTimeTimers =
            timerService.GetEventTimeTimersPerKeyGroup();
        IReadOnlyList<IReadOnlyCollection<TimerHeapInternalTimer<int, string>>> processingTimeTimers =
            timerService.GetProcessingTimeTimersPerKeyGroup();

        // finally verify that the actual timers per key group sets are the expected ones.
        for (int i = 0; i < expectedTimerSets.Length; i++)
        {
            Assert.Equal(expectedTimerSets[i], eventTimeTimers[i].ToHashSet());
            Assert.Equal(expectedTimerSets[i], processingTimeTimers[i].ToHashSet());
        }
    }

    /// <summary>Verify that we only ever have one processing-time task registered at the
    /// <see cref="IProcessingTimeService"/>.</summary>
    [Theory]
    [MemberData(nameof(KeyRanges))]
    public void TestOnlySetsOnePhysicalProcessingTimeTimer(int start, int end, int maxParallelism)
    {
        var fixture = new Fixture(start, end, maxParallelism);
        InternalTimerServiceImpl<int, string> timerService = fixture.TimerService;
        TestProcessingTimeService processingTimeService = fixture.ProcessingTimeService;

        fixture.KeyContext.SetCurrentKey(fixture.GetKeys(1)[0]);
        timerService.RegisterProcessingTimeTimer("ciao", 10);
        timerService.RegisterProcessingTimeTimer("ciao", 20);
        timerService.RegisterProcessingTimeTimer("ciao", 30);
        timerService.RegisterProcessingTimeTimer("hello", 10);
        timerService.RegisterProcessingTimeTimer("hello", 20);

        AssertProcessingTimeTimers(5, 3, 2);
        AssertPhysicalTimer(10);

        processingTimeService.SetCurrentTime(10);
        AssertProcessingTimeTimers(3, 2, 1);
        AssertPhysicalTimer(20);

        processingTimeService.SetCurrentTime(20);
        AssertProcessingTimeTimers(1, 1, 0);
        AssertPhysicalTimer(30);

        processingTimeService.SetCurrentTime(30);
        Assert.Equal(0, timerService.NumProcessingTimeTimers());
        Assert.Equal(0, processingTimeService.NumActiveTimers);

        timerService.RegisterProcessingTimeTimer("ciao", 40);
        Assert.Equal(1, processingTimeService.NumActiveTimers);

        void AssertProcessingTimeTimers(int all, int ciao, int hello)
        {
            Assert.Equal(all, timerService.NumProcessingTimeTimers());
            Assert.Equal(ciao, timerService.NumProcessingTimeTimers("ciao"));
            Assert.Equal(hello, timerService.NumProcessingTimeTimers("hello"));
        }

        void AssertPhysicalTimer(long timestamp) =>
            Assert.Equal([timestamp], processingTimeService.ActiveTimerTimestamps);
    }

    /// <summary>Verify that registering a processing-time timer that is earlier than the existing timers
    /// removes the one physical timer and creates one for the earlier timestamp
    /// <see cref="IProcessingTimeService"/>.</summary>
    [Theory]
    [MemberData(nameof(KeyRanges))]
    public void TestRegisterEarlierProcessingTimerMovesPhysicalProcessingTimer(
        int start, int end, int maxParallelism)
    {
        var fixture = new Fixture(start, end, maxParallelism);

        fixture.KeyContext.SetCurrentKey(fixture.GetKeys(1)[0]);
        fixture.TimerService.RegisterProcessingTimeTimer("ciao", 20);
        Assert.Equal(1, fixture.TimerService.NumProcessingTimeTimers());
        Assert.Equal(1, fixture.ProcessingTimeService.NumActiveTimers);
        Assert.Equal([20L], fixture.ProcessingTimeService.ActiveTimerTimestamps);

        fixture.TimerService.RegisterProcessingTimeTimer("ciao", 10);
        Assert.Equal(2, fixture.TimerService.NumProcessingTimeTimers());
        Assert.Equal(1, fixture.ProcessingTimeService.NumActiveTimers);
        Assert.Equal([10L], fixture.ProcessingTimeService.ActiveTimerTimestamps);
    }

    [Theory]
    [MemberData(nameof(KeyRanges))]
    public void TestRegisteringProcessingTimeTimerInOnProcessingTimeDoesNotLeakPhysicalTimers(
        int start, int end, int maxParallelism)
    {
        var fixture = new Fixture(start, end, maxParallelism);
        InternalTimerServiceImpl<int, string> timerService = fixture.TimerService;
        TestProcessingTimeService processingTimeService = fixture.ProcessingTimeService;

        fixture.KeyContext.SetCurrentKey(fixture.GetKeys(1)[0]);
        timerService.RegisterProcessingTimeTimer("ciao", 10);
        Assert.Equal(1, timerService.NumProcessingTimeTimers());
        Assert.Equal(1, processingTimeService.NumActiveTimers);
        Assert.Equal([10L], processingTimeService.ActiveTimerTimestamps);

        fixture.Triggerable.Callback = _ => timerService.RegisterProcessingTimeTimer("ciao", 20);
        processingTimeService.SetCurrentTime(10);
        Assert.Equal(1, processingTimeService.NumActiveTimers);
        Assert.Equal([20L], processingTimeService.ActiveTimerTimestamps);

        fixture.Triggerable.Callback = _ => timerService.RegisterProcessingTimeTimer("ciao", 30);
        processingTimeService.SetCurrentTime(20);
        Assert.Equal(1, timerService.NumProcessingTimeTimers());
        Assert.Equal(1, processingTimeService.NumActiveTimers);
        Assert.Equal([30L], processingTimeService.ActiveTimerTimestamps);
    }

    [Fact]
    public void TestCurrentProcessingTime()
    {
        var fixture = new Fixture(2, 5, 6);

        fixture.ProcessingTimeService.SetCurrentTime(17L);
        Assert.Equal(17L, fixture.TimerService.CurrentProcessingTime());

        fixture.ProcessingTimeService.SetCurrentTime(42);
        Assert.Equal(42L, fixture.TimerService.CurrentProcessingTime());
    }

    [Fact]
    public void TestCurrentEventTime()
    {
        var fixture = new Fixture(2, 5, 6);

        fixture.TimerService.AdvanceWatermark(17);
        Assert.Equal(17, fixture.TimerService.CurrentWatermark());

        fixture.TimerService.AdvanceWatermark(42);
        Assert.Equal(42, fixture.TimerService.CurrentWatermark());
    }

    /// <summary>This also verifies that we don't have leakage between keys/namespaces.</summary>
    [Theory]
    [MemberData(nameof(KeyRanges))]
    public void TestSetAndFireEventTimeTimers(int start, int end, int maxParallelism)
    {
        var fixture = new Fixture(start, end, maxParallelism);
        InternalTimerServiceImpl<int, string> timerService = fixture.TimerService;

        // get two different keys
        int[] keys = fixture.GetKeys(2);
        foreach (int key in keys)
        {
            fixture.KeyContext.SetCurrentKey(key);
            timerService.RegisterEventTimeTimer("ciao", 10);
            timerService.RegisterEventTimeTimer("hello", 10);
        }
        Assert.Equal(4, timerService.NumEventTimeTimers());
        Assert.Equal(2, timerService.NumEventTimeTimers("hello"));
        Assert.Equal(2, timerService.NumEventTimeTimers("ciao"));

        timerService.AdvanceWatermark(10);

        Assert.Equal(4, fixture.TaskIOMetricGroup.NumFiredTimers.Count);
        AssertFired(
            fixture.Triggerable.EventTimeTimers,
            (keys[0], "ciao"),
            (keys[0], "hello"),
            (keys[1], "ciao"),
            (keys[1], "hello"));
        Assert.Equal(0, timerService.NumEventTimeTimers());
    }

    /// <summary>This also verifies that we don't have leakage between keys/namespaces.</summary>
    [Theory]
    [MemberData(nameof(KeyRanges))]
    public void TestSetAndFireProcessingTimeTimers(int start, int end, int maxParallelism)
    {
        var fixture = new Fixture(start, end, maxParallelism);
        InternalTimerServiceImpl<int, string> timerService = fixture.TimerService;

        // get two different keys
        int[] keys = fixture.GetKeys(2);
        foreach (int key in keys)
        {
            fixture.KeyContext.SetCurrentKey(key);
            timerService.RegisterProcessingTimeTimer("ciao", 10);
            timerService.RegisterProcessingTimeTimer("hello", 10);
        }
        Assert.Equal(4, timerService.NumProcessingTimeTimers());
        Assert.Equal(2, timerService.NumProcessingTimeTimers("hello"));
        Assert.Equal(2, timerService.NumProcessingTimeTimers("ciao"));

        fixture.ProcessingTimeService.SetCurrentTime(10);

        Assert.Equal(4, fixture.TaskIOMetricGroup.NumFiredTimers.Count);
        AssertFired(
            fixture.Triggerable.ProcessingTimeTimers,
            (keys[0], "ciao"),
            (keys[0], "hello"),
            (keys[1], "ciao"),
            (keys[1], "hello"));
        Assert.Equal(0, timerService.NumProcessingTimeTimers());
    }

    /// <summary>
    /// This also verifies that we don't have leakage between keys/namespaces.
    ///
    /// <para>This also verifies that deleted timers don't fire.</para>
    /// </summary>
    [Theory]
    [MemberData(nameof(KeyRanges))]
    public void TestDeleteEventTimeTimers(int start, int end, int maxParallelism)
    {
        var fixture = new Fixture(start, end, maxParallelism);
        InternalTimerServiceImpl<int, string> timerService = fixture.TimerService;

        // get two different keys
        int[] keys = fixture.GetKeys(2);
        foreach (int key in keys)
        {
            fixture.KeyContext.SetCurrentKey(key);
            timerService.RegisterEventTimeTimer("ciao", 10);
            timerService.RegisterEventTimeTimer("hello", 10);
        }
        Assert.Equal(4, timerService.NumEventTimeTimers());

        fixture.KeyContext.SetCurrentKey(keys[0]);
        timerService.DeleteEventTimeTimer("hello", 10);
        fixture.KeyContext.SetCurrentKey(keys[1]);
        timerService.DeleteEventTimeTimer("ciao", 10);

        Assert.Equal(2, timerService.NumEventTimeTimers());
        Assert.Equal(1, timerService.NumEventTimeTimers("hello"));
        Assert.Equal(1, timerService.NumEventTimeTimers("ciao"));

        timerService.AdvanceWatermark(10);

        AssertFired(fixture.Triggerable.EventTimeTimers, (keys[0], "ciao"), (keys[1], "hello"));
        Assert.Equal(0, timerService.NumEventTimeTimers());
    }

    /// <summary>
    /// This also verifies that we don't have leakage between keys/namespaces.
    ///
    /// <para>This also verifies that deleted timers don't fire.</para>
    /// </summary>
    [Theory]
    [MemberData(nameof(KeyRanges))]
    public void TestDeleteProcessingTimeTimers(int start, int end, int maxParallelism)
    {
        var fixture = new Fixture(start, end, maxParallelism);
        InternalTimerServiceImpl<int, string> timerService = fixture.TimerService;

        // get two different keys
        int[] keys = fixture.GetKeys(2);
        foreach (int key in keys)
        {
            fixture.KeyContext.SetCurrentKey(key);
            timerService.RegisterProcessingTimeTimer("ciao", 10);
            timerService.RegisterProcessingTimeTimer("hello", 10);
        }
        Assert.Equal(4, timerService.NumProcessingTimeTimers());

        fixture.KeyContext.SetCurrentKey(keys[0]);
        timerService.DeleteProcessingTimeTimer("hello", 10);
        fixture.KeyContext.SetCurrentKey(keys[1]);
        timerService.DeleteProcessingTimeTimer("ciao", 10);

        Assert.Equal(2, timerService.NumProcessingTimeTimers());
        Assert.Equal(1, timerService.NumProcessingTimeTimers("hello"));
        Assert.Equal(1, timerService.NumProcessingTimeTimers("ciao"));

        fixture.ProcessingTimeService.SetCurrentTime(10);

        AssertFired(fixture.Triggerable.ProcessingTimeTimers, (keys[0], "ciao"), (keys[1], "hello"));
        Assert.Equal(0, timerService.NumProcessingTimeTimers());
    }

    [Theory]
    [MemberData(nameof(KeyRanges))]
    public void TestForEachEventTimeTimers(int start, int end, int maxParallelism)
    {
        var fixture = new Fixture(start, end, maxParallelism);

        (int Key, string Namespace, long Timestamp)[] timers = GetTimers(fixture.GetKeys(2));
        foreach ((int key, string ns, long timestamp) in timers)
        {
            fixture.KeyContext.SetCurrentKey(key);
            fixture.TimerService.RegisterEventTimeTimer(ns, timestamp);
        }

        var results = new List<(int, string, long)>();
        fixture.TimerService.ForEachEventTimeTimer(
            (ns, timestamp) => results.Add((fixture.KeyContext.CurrentKey, ns, timestamp)));

        Assert.Equal(timers.Order(), results.Order());
    }

    [Theory]
    [MemberData(nameof(KeyRanges))]
    public void TestForEachProcessingTimeTimers(int start, int end, int maxParallelism)
    {
        var fixture = new Fixture(start, end, maxParallelism);

        (int Key, string Namespace, long Timestamp)[] timers = GetTimers(fixture.GetKeys(2));
        foreach ((int key, string ns, long timestamp) in timers)
        {
            fixture.KeyContext.SetCurrentKey(key);
            fixture.TimerService.RegisterProcessingTimeTimer(ns, timestamp);
        }

        var results = new List<(int, string, long)>();
        fixture.TimerService.ForEachProcessingTimeTimer(
            (ns, timestamp) => results.Add((fixture.KeyContext.CurrentKey, ns, timestamp)));

        Assert.Equal(timers.Order(), results.Order());
    }

    private static (int Key, string Namespace, long Timestamp)[] GetTimers(int[] keys) =>
        [(keys[0], "ciao", 10L), (keys[0], "hello", 10L), (keys[1], "ciao", 10L), (keys[1], "hello", 10L)];

    [Theory]
    [MemberData(nameof(KeyRanges))]
    public void TestSnapshotAndRestore(int start, int end, int maxParallelism)
    {
        var fixture = new Fixture(start, end, maxParallelism);

        // get two different keys
        int[] keys = fixture.GetKeys(2);
        fixture.RegisterTimersForSnapshot(keys);

        Dictionary<int, byte[]> snapshot = Snapshot(fixture.TimerService, fixture.KeyGroupRange);
        var restored = new Fixture(start, end, maxParallelism, snapshot);
        restored.ProcessingTimeService.SetCurrentTime(10);
        restored.TimerService.AdvanceWatermark(10);

        AssertFired(restored.Triggerable.ProcessingTimeTimers, (keys[0], "ciao"), (keys[1], "hello"));
        AssertFired(restored.Triggerable.EventTimeTimers, (keys[0], "hello"), (keys[1], "ciao"));
        Assert.Equal(0, restored.TimerService.NumEventTimeTimers());
    }

    /// <summary>This test checks whether timers are assigned to correct key groups and whether
    /// snapshot/restore respects key groups.</summary>
    [Theory]
    [MemberData(nameof(KeyRanges))]
    public void TestSnapshotAndRebalancingRestore(int start, int end, int maxParallelism)
    {
        var fixture = new Fixture(start, end, maxParallelism);

        // get two sub key-ranges so that we can restore two ranges separately
        int midpoint = start + ((end - start) / 2);
        var subKeyGroupRange1 = new KeyGroupRange(start, midpoint);
        var subKeyGroupRange2 = new KeyGroupRange(midpoint + 1, end);

        // get two different keys, one per sub range
        int key1 = GetKeysInKeyGroupRange(subKeyGroupRange1, maxParallelism).First();
        int key2 = GetKeysInKeyGroupRange(subKeyGroupRange2, maxParallelism).First();
        fixture.RegisterTimersForSnapshot([key1, key2]);

        // one map per sub key-group range
        Dictionary<int, byte[]> snapshot1 = Snapshot(fixture.TimerService, subKeyGroupRange1);
        Dictionary<int, byte[]> snapshot2 = Snapshot(fixture.TimerService, subKeyGroupRange2);

        // from now on we need everything twice. once per sub key-group range
        var restored1 = new Fixture(start, midpoint, maxParallelism, snapshot1);
        var restored2 = new Fixture(midpoint + 1, end, maxParallelism, snapshot2);

        restored1.ProcessingTimeService.SetCurrentTime(10);
        restored1.TimerService.AdvanceWatermark(10);
        AssertFired(restored1.Triggerable.ProcessingTimeTimers, (key1, "ciao"));
        AssertFired(restored1.Triggerable.EventTimeTimers, (key1, "hello"));
        Assert.Equal(0, restored1.TimerService.NumEventTimeTimers());

        restored2.ProcessingTimeService.SetCurrentTime(10);
        restored2.TimerService.AdvanceWatermark(10);
        AssertFired(restored2.Triggerable.ProcessingTimeTimers, (key2, "hello"));
        AssertFired(restored2.Triggerable.EventTimeTimers, (key2, "ciao"));
        Assert.Equal(0, restored2.TimerService.NumEventTimeTimers());
    }

    /// <summary>Not in Java: advancing the watermark stops after the timer that asks for it, and goes on with
    /// the next call.</summary>
    [Fact]
    public void TryAdvanceWatermarkStopsAfterATimer()
    {
        var fixture = new Fixture(2, 5, 6);
        fixture.KeyContext.SetCurrentKey(fixture.GetKeys(1)[0]);
        for (int time = 1; time <= 5; time++)
        {
            fixture.TimerService.RegisterEventTimeTimer("ns", time);
        }

        int calls = 0;
        Assert.False(fixture.TimerService.TryAdvanceWatermark(4, () => ++calls == 2));
        Assert.Equal([1L, 2L], fixture.Triggerable.EventTimeTimers.Select(timer => timer.Timestamp));
        Assert.Equal(4, fixture.TimerService.CurrentWatermark());

        Assert.True(fixture.TimerService.TryAdvanceWatermark(4, () => false));
        Assert.Equal([1L, 2L, 3L, 4L], fixture.Triggerable.EventTimeTimers.Select(timer => timer.Timestamp));
        Assert.Equal(1, fixture.TimerService.NumEventTimeTimers());
    }

    /// <summary>Not in Java: no timer fires after the task has been cancelled.</summary>
    [Fact]
    public void NoTimerFiresAfterCancellation()
    {
        var cancellationContext = new TestCancellationContext();
        var fixture = new Fixture(2, 5, 6, cancellationContext: cancellationContext);
        fixture.KeyContext.SetCurrentKey(fixture.GetKeys(1)[0]);
        for (int time = 1; time <= 3; time++)
        {
            fixture.TimerService.RegisterEventTimeTimer("ns", time);
            fixture.TimerService.RegisterProcessingTimeTimer("ns", time);
        }
        fixture.Triggerable.Callback = _ => cancellationContext.IsCancelled = true;

        fixture.TimerService.AdvanceWatermark(3);
        ((IProcessingTimeCallback)fixture.TimerService).OnProcessingTime(3);

        Assert.Single(fixture.Triggerable.EventTimeTimers);
        Assert.Empty(fixture.Triggerable.ProcessingTimeTimers);
    }

    /// <summary>Not in Java: the number zero is a key like any other, so the service has to notice if there
    /// is no key.</summary>
    [Fact]
    public void TimersNeedAKey()
    {
        var fixture = new Fixture(0, 5, 6);
        InternalTimerServiceImpl<int, string> timerService = fixture.TimerService;

        Assert.Throws<InvalidOperationException>(() => timerService.RegisterEventTimeTimer("ns", 1));
        Assert.Throws<InvalidOperationException>(() => timerService.RegisterProcessingTimeTimer("ns", 1));
        Assert.Throws<InvalidOperationException>(() => timerService.DeleteEventTimeTimer("ns", 1));
        Assert.Throws<InvalidOperationException>(() => timerService.DeleteProcessingTimeTimer("ns", 1));

        fixture.KeyContext.SetCurrentKey(0);
        timerService.RegisterEventTimeTimer("ns", 1);
        Assert.Equal(1, timerService.NumEventTimeTimers());
    }

    /// <summary>Not in Java: a timer that is registered twice fires once.</summary>
    [Fact]
    public void ATimerIsOnlyRegisteredOnce()
    {
        var fixture = new Fixture(0, 5, 6);
        fixture.KeyContext.SetCurrentKey(0);
        for (int i = 0; i < 2; i++)
        {
            fixture.TimerService.RegisterEventTimeTimer("ns", 1);
            fixture.TimerService.RegisterProcessingTimeTimer("ns", 1);
        }

        fixture.TimerService.AdvanceWatermark(1);
        fixture.ProcessingTimeService.SetCurrentTime(1);

        Assert.Single(fixture.Triggerable.EventTimeTimers);
        Assert.Single(fixture.Triggerable.ProcessingTimeTimers);
    }

    /// <summary>Not in Java: a service can be started again with the same serializers, which does nothing,
    /// but not with others.</summary>
    [Fact]
    public void AServiceKeepsItsSerializers()
    {
        var fixture = new Fixture(0, 5, 6);
        var triggerable = new RecordingTriggerable<int, string>();

        fixture.TimerService.StartTimerService(
            IntSerializer.Instance, StringSerializer.Instance, triggerable);
        fixture.KeyContext.SetCurrentKey(0);
        fixture.TimerService.RegisterEventTimeTimer("ns", 1);
        fixture.TimerService.AdvanceWatermark(1);
        Assert.Empty(triggerable.EventTimeTimers);
        Assert.Single(fixture.Triggerable.EventTimeTimers);

        TypeSerializer<string> otherSerializer = NullableSerializer.Wrap(StringSerializer.Instance, false);
        Assert.Throws<ArgumentException>(() =>
            fixture.TimerService.StartTimerService(IntSerializer.Instance, otherSerializer, triggerable));
    }

    /// <summary>Not in Java: timers that have been restored, but whose service nobody has asked for, are part
    /// of the next snapshot. Java fails with a NullPointerException.</summary>
    [Fact]
    public void TimersOfAServiceThatHasNotBeenStartedAreKept()
    {
        var fixture = new Fixture(0, 5, 6);
        int[] keys = fixture.GetKeys(2);
        fixture.RegisterTimersForSnapshot(keys);
        Dictionary<int, byte[]> snapshot = Snapshot(fixture.TimerService, fixture.KeyGroupRange);

        var notStarted = new Fixture(0, 5, 6, snapshot, isStarted: false);
        Dictionary<int, byte[]> nextSnapshot = Snapshot(notStarted.TimerService, fixture.KeyGroupRange);
        Assert.Equal(snapshot, nextSnapshot);

        var restored = new Fixture(0, 5, 6, nextSnapshot);
        restored.TimerService.AdvanceWatermark(10);
        AssertFired(restored.Triggerable.EventTimeTimers, (keys[0], "hello"), (keys[1], "ciao"));
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void OnlyTimersOfTheKeyGroupsOfTheServiceCanBeRestored()
    {
        var fixture = new Fixture(0, 5, 6);
        Dictionary<int, byte[]> snapshot = Snapshot(fixture.TimerService, fixture.KeyGroupRange);

        var exception = Assert.Throws<ArgumentException>(() => new Fixture(0, 2, 6, snapshot));

        Assert.Equal("Key Group 3 does not belong to the local range.", exception.Message);
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestInitializeWatermark()
    {
        InternalTimerServiceImpl<int, string> timerService = new Fixture(0, 5, 6).TimerService;
        Assert.Equal(long.MinValue, timerService.CurrentWatermark());

        timerService.InitializeWatermark(5);

        Assert.Equal(5, timerService.CurrentWatermark());
    }

    // ------------------------------------------------------------------------

    private static void AssertFired(
        List<IInternalTimer<int, string>> timers, params (int Key, string Namespace)[] expected)
    {
        Assert.All(timers, timer => Assert.Equal(10, timer.Timestamp));
        Assert.Equal(expected.Order(), timers.Select(timer => (timer.Key, timer.Namespace)).Order());
    }

    private static IEnumerable<int> GetKeysInKeyGroupRange(KeyGroupRange range, int maxParallelism)
    {
        var random = new Random(42);
        while (true)
        {
            int key = random.Next(int.MinValue, int.MaxValue);
            if (range.Contains(KeyGroupRangeAssignment.AssignToKeyGroup(key, maxParallelism)))
            {
                yield return key;
            }
        }
    }

    private static Dictionary<int, byte[]> Snapshot(
        InternalTimerServiceImpl<int, string> timerService, KeyGroupRange keyGroups)
    {
        var snapshot = new Dictionary<int, byte[]>();
        foreach (int keyGroupIndex in keyGroups)
        {
            using var outStream = new MemoryStream();
            timerService
                .GetSnapshotWriter(InternalTimerServiceSerializationProxy.CurrentVersion, keyGroupIndex)
                .WriteTimersSnapshot(new DataOutputViewStreamWrapper(outStream));
            snapshot[keyGroupIndex] = outStream.ToArray();
        }
        return snapshot;
    }

    private static HeapPriorityQueueSetFactory CreateQueueFactory(
        KeyGroupRange keyGroupRange, int numKeyGroups) =>
        new(keyGroupRange, numKeyGroups, 128);

    private static InternalTimerServiceImpl<int, string> CreateAndStartInternalTimerService(
        ITriggerable<int, string> triggerable,
        IKeyContext<int> keyContext,
        IProcessingTimeService processingTimeService,
        KeyGroupRange keyGroupList,
        IPriorityQueueSetFactory priorityQueueSetFactory)
    {
        InternalTimerServiceImpl<int, string> service = CreateInternalTimerService(
            UnregisteredMetricGroups.CreateUnregisteredTaskMetricGroup().IOMetricGroup,
            keyGroupList,
            keyContext,
            processingTimeService,
            priorityQueueSetFactory);
        service.StartTimerService(IntSerializer.Instance, StringSerializer.Instance, triggerable);
        return service;
    }

    private static InternalTimerServiceImpl<int, string> CreateInternalTimerService(
        TaskIOMetricGroup taskIOMetricGroup,
        KeyGroupRange keyGroupsList,
        IKeyContext<int> keyContext,
        IProcessingTimeService processingTimeService,
        IPriorityQueueSetFactory priorityQueueSetFactory,
        IStreamTaskCancellationContext? cancellationContext = null)
    {
        var timerSerializer =
            new TimerSerializer<int, string>(IntSerializer.Instance, StringSerializer.Instance);
        return new InternalTimerServiceImpl<int, string>(
            taskIOMetricGroup,
            keyGroupsList,
            keyContext,
            processingTimeService,
            priorityQueueSetFactory.Create("__test_processing_timers", timerSerializer),
            priorityQueueSetFactory.Create("__test_event_timers", timerSerializer),
            cancellationContext ?? IStreamTaskCancellationContext.AlwaysRunning());
    }

    /// <summary>A started timer service with all that belongs to it.</summary>
    private sealed class Fixture
    {
        private readonly int _maxParallelism;

        public Fixture(
            int startKeyGroup,
            int endKeyGroup,
            int maxParallelism,
            Dictionary<int, byte[]>? snapshot = null,
            bool isStarted = true,
            IStreamTaskCancellationContext? cancellationContext = null)
        {
            _maxParallelism = maxParallelism;
            KeyGroupRange = new KeyGroupRange(startKeyGroup, endKeyGroup);
            TimerService = CreateInternalTimerService(
                TaskIOMetricGroup,
                KeyGroupRange,
                KeyContext,
                ProcessingTimeService,
                CreateQueueFactory(KeyGroupRange, maxParallelism),
                cancellationContext);
            foreach ((int keyGroupIndex, byte[] timers) in snapshot ?? [])
            {
                InternalTimersSnapshot restoredSnapshot = InternalTimersSnapshotReaderWriters
                    .GetReaderForVersion(InternalTimerServiceSerializationProxy.CurrentVersion)
                    .ReadTimersSnapshot(new DataInputViewStreamWrapper(new MemoryStream(timers)));
                TimerService.RestoreTimersForKeyGroup(restoredSnapshot, keyGroupIndex);
            }
            if (isStarted)
            {
                TimerService.StartTimerService(
                    IntSerializer.Instance, StringSerializer.Instance, Triggerable);
            }
        }

        public KeyGroupRange KeyGroupRange { get; }

        public InternalTimerServiceImpl<int, string> TimerService { get; }

        public TaskIOMetricGroup TaskIOMetricGroup { get; } =
            UnregisteredMetricGroups.CreateUnregisteredTaskMetricGroup().IOMetricGroup;

        public RecordingTriggerable<int, string> Triggerable { get; } = new();

        public TestKeyContext<int> KeyContext { get; } = new();

        public TestProcessingTimeService ProcessingTimeService { get; } = new();

        public int[] GetKeys(int count) =>
            GetKeysInKeyGroupRange(KeyGroupRange, _maxParallelism).Distinct().Take(count).ToArray();

        public void RegisterTimersForSnapshot(int[] keys)
        {
            KeyContext.SetCurrentKey(keys[0]);
            TimerService.RegisterProcessingTimeTimer("ciao", 10);
            TimerService.RegisterEventTimeTimer("hello", 10);
            KeyContext.SetCurrentKey(keys[1]);
            TimerService.RegisterEventTimeTimer("ciao", 10);
            TimerService.RegisterProcessingTimeTimer("hello", 10);

            Assert.Equal(2, TimerService.NumProcessingTimeTimers());
            Assert.Equal(1, TimerService.NumProcessingTimeTimers("hello"));
            Assert.Equal(1, TimerService.NumProcessingTimeTimers("ciao"));
            Assert.Equal(2, TimerService.NumEventTimeTimers());
            Assert.Equal(1, TimerService.NumEventTimeTimers("hello"));
            Assert.Equal(1, TimerService.NumEventTimeTimers("ciao"));
        }
    }

    private sealed class TestCancellationContext : IStreamTaskCancellationContext
    {
        public bool IsCancelled { get; set; }
    }
}
