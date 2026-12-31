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

using FlinkNet.Annotations;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Runtime.Metrics.Groups;
using FlinkNet.Runtime.State;
using FlinkNet.Streaming.Runtime.Tasks;
using FlinkNet.Util;
using FlinkNet.Util.Concurrent;
using IProcessingTimeCallback = FlinkNet.Api.Common.Operators.IProcessingTimeService.IProcessingTimeCallback;

namespace FlinkNet.Streaming.Api.Operators;

/// <summary>
/// Any <see cref="InternalTimerServiceImpl{TKey, TNamespace}"/>.
///
/// <para>PORT NOTE: stands in for Java's <c>InternalTimerServiceImpl&lt;K, ?&gt;</c>.</para>
/// </summary>
public abstract class InternalTimerServiceImpl
{
    private protected InternalTimerServiceImpl()
    {
    }

    /// <summary>Whether the operator has asked for this service since the start of the task.</summary>
    internal abstract bool IsStarted { get; }

    /// <summary>Fires all event time timers up to the given time.</summary>
    public abstract void AdvanceWatermark(long time);

    /// <summary>Like <see cref="AdvanceWatermark"/>, but stops as soon as possible if the function returns
    /// true.</summary>
    /// <returns>true if following watermarks can be processed immediately. False if the firing timers should
    /// be interrupted as soon as possible.</returns>
    public abstract bool TryAdvanceWatermark(long time, Func<bool> shouldStopAdvancing);

    /// <summary>Restore the timers (both processing and event time ones) for a given
    /// <paramref name="keyGroupIdx"/>.</summary>
    /// <param name="restoredSnapshot">the restored snapshot containing the key-group's timers, and the
    /// serializers that were used to write them</param>
    /// <param name="keyGroupIdx">the id of the key-group to be put in the snapshot.</param>
    public abstract void RestoreTimersForKeyGroup(InternalTimersSnapshot restoredSnapshot, int keyGroupIdx);

    /// <summary>Creates a writer for the timers (both processing and event time ones) of a given key
    /// group.</summary>
    /// <param name="version">the version of the format</param>
    /// <param name="keyGroupIdx">the id of the key-group to be put in the snapshot.</param>
    internal abstract InternalTimersSnapshotReaderWriters.IInternalTimersSnapshotWriter GetSnapshotWriter(
        int version, int keyGroupIdx);

    [VisibleForTesting]
    public abstract int NumProcessingTimeTimers();

    [VisibleForTesting]
    public abstract int NumEventTimeTimers();

    /// <summary>Creates the exception for a new serializer that does not fit to the restored
    /// timers.</summary>
    /// <param name="name">key or namespace</param>
    internal static InvalidOperationException NewIncompatibleSerializerException(string name) =>
        new($"Tried to initialize restored TimerService with new {name} serializer that requires migration"
            + " or is incompatible.");

    /// <summary>Creates the exception for a service that is started again with other serializers.</summary>
    internal static ArgumentException NewDifferentSerializersException() =>
        new("Already initialized Timer Service tried to be initialized with different key and namespace"
            + " serializers.");
}

/// <summary><see cref="IInternalTimerService{TNamespace}"/> that stores timers on the heap.</summary>
/// <typeparam name="TKey">Type of the keys to which timers are scoped.</typeparam>
/// <typeparam name="TNamespace">Type of the namespace to which timers are scoped.</typeparam>
public class InternalTimerServiceImpl<TKey, TNamespace>
    : InternalTimerServiceImpl, IInternalTimerService<TNamespace>, IProcessingTimeCallback
{
    private readonly IProcessingTimeService _processingTimeService;

    private readonly TaskIOMetricGroup _taskIOMetricGroup;

    private readonly IKeyContext<TKey> _keyContext;

    /// <summary>Processing time timers that are currently in-flight.</summary>
    private readonly IKeyGroupedInternalPriorityQueue<TimerHeapInternalTimer<TKey, TNamespace>>
        _processingTimeTimersQueue;

    /// <summary>Event time timers that are currently in-flight.</summary>
    private readonly IKeyGroupedInternalPriorityQueue<TimerHeapInternalTimer<TKey, TNamespace>>
        _eventTimeTimersQueue;

    /// <summary>Context that allows us to stop firing timers if the containing task has been
    /// cancelled.</summary>
    private readonly IStreamTaskCancellationContext _cancellationContext;

    /// <summary>Information concerning the local key-group range.</summary>
    private readonly KeyGroupRange _localKeyGroupRange;

    /// <summary>The local event time, as denoted by the last received
    /// <see cref="Watermarks.Watermark"/>.</summary>
    private long _currentWatermark = long.MinValue;

    /// <summary>The one and only future (if any) registered to execute the next
    /// <see cref="ITriggerable{TKey, TNamespace}"/> action, when its (processing) time arrives.</summary>
    private IScheduledFuture? _nextTimer;

    // Variables to be set when the service is started.

    private TypeSerializer<TKey>? _keySerializer;

    private TypeSerializer<TNamespace>? _namespaceSerializer;

    private ITriggerable<TKey, TNamespace>? _triggerTarget;

    private bool _isInitialized;

    private TypeSerializer<TKey>? _keyDeserializer;

    private TypeSerializer<TNamespace>? _namespaceDeserializer;

    /// <summary>The restored timers snapshot, if any.</summary>
    private InternalTimersSnapshot<TKey, TNamespace>? _restoredTimersSnapshot;

    internal InternalTimerServiceImpl(
        TaskIOMetricGroup taskIOMetricGroup,
        KeyGroupRange localKeyGroupRange,
        IKeyContext<TKey> keyContext,
        IProcessingTimeService processingTimeService,
        IKeyGroupedInternalPriorityQueue<TimerHeapInternalTimer<TKey, TNamespace>> processingTimeTimersQueue,
        IKeyGroupedInternalPriorityQueue<TimerHeapInternalTimer<TKey, TNamespace>> eventTimeTimersQueue,
        IStreamTaskCancellationContext cancellationContext)
    {
        ArgumentNullException.ThrowIfNull(taskIOMetricGroup);
        ArgumentNullException.ThrowIfNull(localKeyGroupRange);
        ArgumentNullException.ThrowIfNull(keyContext);
        ArgumentNullException.ThrowIfNull(processingTimeService);
        ArgumentNullException.ThrowIfNull(processingTimeTimersQueue);
        ArgumentNullException.ThrowIfNull(eventTimeTimersQueue);
        ArgumentNullException.ThrowIfNull(cancellationContext);
        _taskIOMetricGroup = taskIOMetricGroup;
        _localKeyGroupRange = localKeyGroupRange;
        _keyContext = keyContext;
        _processingTimeService = processingTimeService;
        _processingTimeTimersQueue = processingTimeTimersQueue;
        _eventTimeTimersQueue = eventTimeTimersQueue;
        _cancellationContext = cancellationContext;
    }

    /// <summary>
    /// Starts the local <see cref="InternalTimerServiceImpl{TKey, TNamespace}"/> by:
    ///
    /// <list type="number">
    /// <item><description>Setting the <paramref name="keySerializer"/> and
    /// <paramref name="namespaceSerializer"/> for the timers it will contain.</description></item>
    /// <item><description>Setting the <paramref name="triggerTarget"/> which contains the action to be
    /// performed when a timer fires.</description></item>
    /// <item><description>Re-registering timers that were retrieved after recovering from a node failure, if
    /// any.</description></item>
    /// </list>
    ///
    /// <para>This method can be called multiple times, as long as it is called with the same
    /// serializers.</para>
    /// </summary>
    public void StartTimerService(
        TypeSerializer<TKey> keySerializer,
        TypeSerializer<TNamespace> namespaceSerializer,
        ITriggerable<TKey, TNamespace> triggerTarget)
    {
        if (_isInitialized)
        {
            if (!(_keySerializer!.Equals(keySerializer) && _namespaceSerializer!.Equals(namespaceSerializer)))
            {
                throw NewDifferentSerializersException();
            }
            return;
        }

        ArgumentNullException.ThrowIfNull(keySerializer);
        ArgumentNullException.ThrowIfNull(namespaceSerializer);
        ArgumentNullException.ThrowIfNull(triggerTarget);

        // the following is the case where we restore
        if (_restoredTimersSnapshot is not null)
        {
            keySerializer = GetCompatibleSerializer(
                keySerializer, _restoredTimersSnapshot.KeySerializerSnapshot, "key");
            namespaceSerializer = GetCompatibleSerializer(
                namespaceSerializer, _restoredTimersSnapshot.NamespaceSerializerSnapshot, "namespace");
            _restoredTimersSnapshot = null;
        }
        _keySerializer = keySerializer;
        _namespaceSerializer = namespaceSerializer;
        _keyDeserializer = null;
        _namespaceDeserializer = null;

        _triggerTarget = triggerTarget;

        // re-register the restored timers (if any)
        if (_processingTimeTimersQueue.Peek() is { } headTimer)
        {
            _nextTimer = _processingTimeService.RegisterTimer(headTimer.Timestamp, this);
        }
        _isInitialized = true;
    }

    /// <inheritdoc/>
    internal override bool IsStarted => _isInitialized;

    private static TypeSerializer<T> GetCompatibleSerializer<T>(
        TypeSerializer<T> serializer, TypeSerializerSnapshot<T> restoredSnapshot, string name)
    {
        TypeSerializerSchemaCompatibility<T> compatibility =
            serializer.SnapshotConfiguration().ResolveSchemaCompatibility(restoredSnapshot);
        if (compatibility.IsIncompatible() || compatibility.IsCompatibleAfterMigration())
        {
            throw NewIncompatibleSerializerException(name);
        }
        return compatibility.IsCompatibleAsIs() ? serializer : compatibility.GetReconfiguredSerializer();
    }

    /// <inheritdoc/>
    public long CurrentProcessingTime() => _processingTimeService.GetCurrentProcessingTime();

    /// <inheritdoc/>
    public long CurrentWatermark() => _currentWatermark;

    /// <inheritdoc/>
    public void InitializeWatermark(long watermark) => _currentWatermark = watermark;

    /// <inheritdoc/>
    public void RegisterProcessingTimeTimer(TNamespace ns, long time)
    {
        TimerHeapInternalTimer<TKey, TNamespace>? oldHead = _processingTimeTimersQueue.Peek();
        if (_processingTimeTimersQueue.Add(CreateTimer(ns, time)))
        {
            long nextTriggerTime = oldHead is not null ? oldHead.Timestamp : long.MaxValue;
            // check if we need to re-schedule our timer to earlier
            if (time < nextTriggerTime)
            {
                _nextTimer?.Cancel();
                _nextTimer = _processingTimeService.RegisterTimer(time, this);
            }
        }
    }

    /// <inheritdoc/>
    public void RegisterEventTimeTimer(TNamespace ns, long time) =>
        _eventTimeTimersQueue.Add(CreateTimer(ns, time));

    /// <inheritdoc/>
    public void DeleteProcessingTimeTimer(TNamespace ns, long time) =>
        _processingTimeTimersQueue.Remove(CreateTimer(ns, time));

    /// <inheritdoc/>
    public void DeleteEventTimeTimer(TNamespace ns, long time) =>
        _eventTimeTimersQueue.Remove(CreateTimer(ns, time));

    /// <summary>
    /// Creates a timer for the current key.
    ///
    /// <para>PORT NOTE: in Java, a missing key is null. In .NET, it could be the number zero.</para>
    /// </summary>
    private TimerHeapInternalTimer<TKey, TNamespace> CreateTimer(TNamespace ns, long time) =>
        _keyContext.HasCurrentKey
            ? new(time, _keyContext.CurrentKey!, ns)
            : throw new InvalidOperationException(
                "No key set. Timers can only be registered and deleted in the context of a key.");

    /// <inheritdoc/>
    public void ForEachEventTimeTimer(Action<TNamespace, long> consumer) =>
        ForEachTimer(consumer, _eventTimeTimersQueue);

    /// <inheritdoc/>
    public void ForEachProcessingTimeTimer(Action<TNamespace, long> consumer) =>
        ForEachTimer(consumer, _processingTimeTimersQueue);

    private void ForEachTimer(
        Action<TNamespace, long> consumer,
        IKeyGroupedInternalPriorityQueue<TimerHeapInternalTimer<TKey, TNamespace>> queue)
    {
        ArgumentNullException.ThrowIfNull(consumer);
        foreach (TimerHeapInternalTimer<TKey, TNamespace> timer in queue)
        {
            _keyContext.SetCurrentKey(timer.Key);
            consumer(timer.Namespace, timer.Timestamp);
        }
    }

    void IProcessingTimeCallback.OnProcessingTime(long time)
    {
        // null out the timer in case the ITriggerable calls RegisterProcessingTimeTimer()
        // inside the callback.
        _nextTimer = null;

        TimerHeapInternalTimer<TKey, TNamespace>? timer;
        while ((timer = _processingTimeTimersQueue.Peek()) is not null
            && timer.Timestamp <= time
            && !_cancellationContext.IsCancelled)
        {
            _keyContext.SetCurrentKey(timer.Key);
            _processingTimeTimersQueue.Poll();
            _triggerTarget!.OnProcessingTime(timer);
            _taskIOMetricGroup.NumFiredTimers.Inc();
        }

        if (timer is not null && _nextTimer is null)
        {
            _nextTimer = _processingTimeService.RegisterTimer(timer.Timestamp, this);
        }
    }

    /// <inheritdoc/>
    public override void AdvanceWatermark(long time) => TryAdvanceWatermark(time, NeverStop);

    private static bool NeverStop() => false;

    /// <inheritdoc/>
    public override bool TryAdvanceWatermark(long time, Func<bool> shouldStopAdvancing)
    {
        _currentWatermark = time;

        TimerHeapInternalTimer<TKey, TNamespace>? timer;
        bool interrupted = false;
        while ((timer = _eventTimeTimersQueue.Peek()) is not null
            && timer.Timestamp <= time
            && !_cancellationContext.IsCancelled
            && !interrupted)
        {
            _keyContext.SetCurrentKey(timer.Key);
            _eventTimeTimersQueue.Poll();
            _triggerTarget!.OnEventTime(timer);
            _taskIOMetricGroup.NumFiredTimers.Inc();
            // Check if we should stop advancing after at least one iteration to guarantee progress
            // and prevent a potential starvation.
            interrupted = shouldStopAdvancing();
        }
        return !interrupted;
    }

    /// <summary>
    /// Snapshots the timers (both processing and event time ones) for a given <paramref name="keyGroupIdx"/>.
    ///
    /// <para>PORT NOTE: if the service has restored timers, but has not been started, Java fails. The port
    /// writes them with the serializers that have read them.</para>
    /// </summary>
    /// <param name="keyGroupIdx">the id of the key-group to be put in the snapshot.</param>
    /// <returns>a snapshot containing the timers for the given key-group, and the serializers for
    /// them</returns>
    public InternalTimersSnapshot<TKey, TNamespace> SnapshotTimersForKeyGroup(int keyGroupIdx) =>
        new(
            (_keySerializer ?? _keyDeserializer)!.SnapshotConfiguration(),
            (_namespaceSerializer ?? _namespaceDeserializer)!.SnapshotConfiguration(),
            _eventTimeTimersQueue.GetSubsetForKeyGroup(keyGroupIdx),
            _processingTimeTimersQueue.GetSubsetForKeyGroup(keyGroupIdx));

    /// <inheritdoc/>
    internal override InternalTimersSnapshotReaderWriters.IInternalTimersSnapshotWriter GetSnapshotWriter(
        int version, int keyGroupIdx) =>
        InternalTimersSnapshotReaderWriters.GetWriterForVersion(
            version,
            SnapshotTimersForKeyGroup(keyGroupIdx),
            (_keySerializer ?? _keyDeserializer)!,
            (_namespaceSerializer ?? _namespaceDeserializer)!);

    public TypeSerializer<TKey>? KeySerializer => _keySerializer;

    public TypeSerializer<TNamespace>? NamespaceSerializer => _namespaceSerializer;

    /// <inheritdoc/>
    public override void RestoreTimersForKeyGroup(InternalTimersSnapshot restoredSnapshot, int keyGroupIdx)
    {
        _restoredTimersSnapshot = (InternalTimersSnapshot<TKey, TNamespace>)restoredSnapshot;

        TypeSerializer<TKey> restoredKeySerializer =
            _restoredTimersSnapshot.KeySerializerSnapshot.RestoreSerializer();
        if (_keyDeserializer is not null && !_keyDeserializer.Equals(restoredKeySerializer))
        {
            throw new ArgumentException(
                "Tried to restore timers for the same service with different key serializers.");
        }
        _keyDeserializer = restoredKeySerializer;

        TypeSerializer<TNamespace> restoredNamespaceSerializer =
            _restoredTimersSnapshot.NamespaceSerializerSnapshot.RestoreSerializer();
        if (_namespaceDeserializer is not null && !_namespaceDeserializer.Equals(restoredNamespaceSerializer))
        {
            throw new ArgumentException(
                "Tried to restore timers for the same service with different namespace serializers.");
        }
        _namespaceDeserializer = restoredNamespaceSerializer;

        if (!_localKeyGroupRange.Contains(keyGroupIdx))
        {
            throw new ArgumentException($"Key Group {keyGroupIdx} does not belong to the local range.");
        }

        // restore the event time timers
        _eventTimeTimersQueue.AddAll(_restoredTimersSnapshot.EventTimeTimers);

        // restore the processing time timers
        _processingTimeTimersQueue.AddAll(_restoredTimersSnapshot.ProcessingTimeTimers);
    }

    /// <inheritdoc/>
    public override int NumProcessingTimeTimers() => _processingTimeTimersQueue.Count;

    /// <inheritdoc/>
    public override int NumEventTimeTimers() => _eventTimeTimersQueue.Count;

    [VisibleForTesting]
    public int NumProcessingTimeTimers(TNamespace ns) =>
        CountTimersInNamespace(ns, _processingTimeTimersQueue);

    [VisibleForTesting]
    public int NumEventTimeTimers(TNamespace ns) => CountTimersInNamespace(ns, _eventTimeTimersQueue);

    private static int CountTimersInNamespace(
        TNamespace ns, IKeyGroupedInternalPriorityQueue<TimerHeapInternalTimer<TKey, TNamespace>> queue) =>
        queue.Count(timer => ContentEqualityComparer<TNamespace>.Default.Equals(timer.Namespace, ns));

    [VisibleForTesting]
    internal int LocalKeyGroupRangeStartIdx => _localKeyGroupRange.StartKeyGroup;

    [VisibleForTesting]
    internal IReadOnlyList<IReadOnlyCollection<TimerHeapInternalTimer<TKey, TNamespace>>>
        GetEventTimeTimersPerKeyGroup() => PartitionElementsByKeyGroup(_eventTimeTimersQueue);

    [VisibleForTesting]
    internal IReadOnlyList<IReadOnlyCollection<TimerHeapInternalTimer<TKey, TNamespace>>>
        GetProcessingTimeTimersPerKeyGroup() => PartitionElementsByKeyGroup(_processingTimeTimersQueue);

    private IReadOnlyList<IReadOnlyCollection<TimerHeapInternalTimer<TKey, TNamespace>>>
        PartitionElementsByKeyGroup(
            IKeyGroupedInternalPriorityQueue<TimerHeapInternalTimer<TKey, TNamespace>> keyGroupedQueue) =>
        _localKeyGroupRange.Select(keyGroupedQueue.GetSubsetForKeyGroup).ToArray();
}
