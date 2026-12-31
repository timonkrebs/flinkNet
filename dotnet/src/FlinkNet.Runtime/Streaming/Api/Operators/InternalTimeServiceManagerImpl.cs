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
using FlinkNet.Core.Memory;
using FlinkNet.Runtime.Metrics.Groups;
using FlinkNet.Runtime.State;
using FlinkNet.Streaming.Api.Watermarks;
using FlinkNet.Streaming.Runtime.Tasks;
using FlinkNet.Util;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Streaming.Api.Operators;

/// <summary>Constants and the factory method of <see cref="InternalTimeServiceManagerImpl{TKey}"/>.</summary>
[Internal]
public static class InternalTimeServiceManagerImpl
{
    [VisibleForTesting]
    internal const string TimerStatePrefix = "_timer_state";

    [VisibleForTesting]
    internal const string ProcessingTimerPrefix = TimerStatePrefix + "/processing_";

    [VisibleForTesting]
    internal const string EventTimerPrefix = TimerStatePrefix + "/event_";

    /// <summary>Creates an <see cref="InternalTimeServiceManagerImpl{TKey}"/>.</summary>
    public static readonly IInternalTimeServiceManager.IProvider Provider = new DefaultProvider();

    /// <summary>A factory method for creating the
    /// <see cref="InternalTimeServiceManagerImpl{TKey}"/>.</summary>
    public static InternalTimeServiceManagerImpl<TKey> Create<TKey>(
        TaskIOMetricGroup taskIOMetricGroup,
        IPriorityQueueSetFactory factory,
        KeyGroupRange keyGroupRange,
        IKeyContext<TKey> keyContext,
        IProcessingTimeService processingTimeService,
        IEnumerable<KeyGroupStatePartitionStreamProvider> rawKeyedStates,
        IStreamTaskCancellationContext cancellationContext)
    {
        ArgumentNullException.ThrowIfNull(rawKeyedStates);
        var timeServiceManager = new InternalTimeServiceManagerImpl<TKey>(
            taskIOMetricGroup,
            keyGroupRange,
            keyContext,
            factory,
            processingTimeService,
            cancellationContext);

        // and then initialize the timer services
        foreach (KeyGroupStatePartitionStreamProvider streamProvider in rawKeyedStates)
        {
            int keyGroupIdx = streamProvider.KeyGroupId;
            if (!keyGroupRange.Contains(keyGroupIdx))
            {
                throw new ArgumentException($"Key Group {keyGroupIdx} does not belong to the local range.");
            }
            timeServiceManager.RestoreStateForKeyGroup(streamProvider.GetStream(), keyGroupIdx);
        }
        return timeServiceManager;
    }

    private sealed class DefaultProvider : IInternalTimeServiceManager.IProvider
    {
        public IInternalTimeServiceManager<TKey> Create<TKey>(
            TaskIOMetricGroup taskIOMetricGroup,
            IPriorityQueueSetFactory factory,
            KeyGroupRange keyGroupRange,
            IKeyContext<TKey> keyContext,
            IProcessingTimeService processingTimeService,
            IEnumerable<KeyGroupStatePartitionStreamProvider> rawKeyedStates,
            IStreamTaskCancellationContext cancellationContext) =>
            InternalTimeServiceManagerImpl.Create(
                taskIOMetricGroup,
                factory,
                keyGroupRange,
                keyContext,
                processingTimeService,
                rawKeyedStates,
                cancellationContext);
    }
}

/// <summary>
/// An entity keeping all the time-related services. Right now, this is only a
/// <see cref="InternalTimerServiceImpl{TKey, TNamespace}"/>.
///
/// <para><b>NOTE:</b> These services are only available to keyed operators.</para>
/// </summary>
/// <typeparam name="TKey">The type of keys used for the timers and the registry.</typeparam>
[Internal]
public class InternalTimeServiceManagerImpl<TKey> : IInternalTimeServiceManager<TKey>
{
    private static readonly ILogger Log =
        FlinkLogging.CreateLogger(typeof(InternalTimeServiceManagerImpl));

    private readonly TaskIOMetricGroup _taskIOMetricGroup;

    private readonly KeyGroupRange _localKeyGroupRange;

    private readonly IKeyContext<TKey> _keyContext;

    private readonly IPriorityQueueSetFactory _priorityQueueSetFactory;

    private readonly IProcessingTimeService _processingTimeService;

    private readonly IStreamTaskCancellationContext _cancellationContext;

    private readonly Dictionary<string, InternalTimerServiceImpl> _timerServices = [];

    internal InternalTimeServiceManagerImpl(
        TaskIOMetricGroup taskIOMetricGroup,
        KeyGroupRange localKeyGroupRange,
        IKeyContext<TKey> keyContext,
        IPriorityQueueSetFactory priorityQueueSetFactory,
        IProcessingTimeService processingTimeService,
        IStreamTaskCancellationContext cancellationContext)
    {
        ArgumentNullException.ThrowIfNull(taskIOMetricGroup);
        ArgumentNullException.ThrowIfNull(localKeyGroupRange);
        ArgumentNullException.ThrowIfNull(keyContext);
        ArgumentNullException.ThrowIfNull(priorityQueueSetFactory);
        ArgumentNullException.ThrowIfNull(processingTimeService);
        ArgumentNullException.ThrowIfNull(cancellationContext);
        _taskIOMetricGroup = taskIOMetricGroup;
        _localKeyGroupRange = localKeyGroupRange;
        _keyContext = keyContext;
        _priorityQueueSetFactory = priorityQueueSetFactory;
        _processingTimeService = processingTimeService;
        _cancellationContext = cancellationContext;
    }

    /// <inheritdoc/>
    public IInternalTimerService<TNamespace> GetInternalTimerService<TNamespace>(
        string name,
        TypeSerializer<TKey> keySerializer,
        TypeSerializer<TNamespace> namespaceSerializer,
        ITriggerable<TKey, TNamespace> triggerable)
    {
        if (keySerializer is null)
        {
            throw new ArgumentNullException(
                nameof(keySerializer), "Timers can only be used on keyed operators.");
        }

        var timerSerializer = new TimerSerializer<TKey, TNamespace>(keySerializer, namespaceSerializer);
        InternalTimerServiceImpl<TKey, TNamespace> timerService =
            RegisterOrGetTimerService(name, timerSerializer);
        timerService.StartTimerService(
            timerSerializer.KeySerializer, timerSerializer.NamespaceSerializer, triggerable);
        return timerService;
    }

    internal InternalTimerServiceImpl<TKey, TNamespace> RegisterOrGetTimerService<TNamespace>(
        string name, TimerSerializer<TKey, TNamespace> timerSerializer)
    {
        if (_timerServices.TryGetValue(name, out InternalTimerServiceImpl? registeredService))
        {
            return registeredService as InternalTimerServiceImpl<TKey, TNamespace>
                ?? throw (registeredService.IsStarted
                    ? InternalTimerServiceImpl.NewDifferentSerializersException()
                    : InternalTimerServiceImpl.NewIncompatibleSerializerException("namespace"));
        }
        var timerService = new InternalTimerServiceImpl<TKey, TNamespace>(
            _taskIOMetricGroup,
            _localKeyGroupRange,
            _keyContext,
            _processingTimeService,
            _priorityQueueSetFactory.Create(
                InternalTimeServiceManagerImpl.ProcessingTimerPrefix + name, timerSerializer),
            _priorityQueueSetFactory.Create(
                InternalTimeServiceManagerImpl.EventTimerPrefix + name, timerSerializer),
            _cancellationContext);
        _timerServices.Add(name, timerService);
        return timerService;
    }

    internal IReadOnlyDictionary<string, InternalTimerServiceImpl> RegisteredTimerServices => _timerServices;

    /// <inheritdoc/>
    public void AdvanceWatermark(Watermark watermark)
    {
        foreach (InternalTimerServiceImpl service in _timerServices.Values)
        {
            service.AdvanceWatermark(watermark.Timestamp);
        }
    }

    /// <inheritdoc/>
    public bool TryAdvanceWatermark(Watermark watermark, Func<bool> shouldStopAdvancing)
    {
        foreach (InternalTimerServiceImpl service in _timerServices.Values)
        {
            if (!service.TryAdvanceWatermark(watermark.Timestamp, shouldStopAdvancing))
            {
                return false;
            }
        }
        return true;
    }

    // ---------------- Fault Tolerance Methods ----------------

    /// <inheritdoc/>
    public void SnapshotToRawKeyedState(KeyedStateCheckpointOutputStream output, string operatorName)
    {
        try
        {
            foreach (int keyGroupIdx in output.KeyGroupList)
            {
                output.StartNewKeyGroup(keyGroupIdx);
                new InternalTimerServiceSerializationProxy<TKey>(this, keyGroupIdx)
                    .Write(new DataOutputViewStreamWrapper(output));
            }
        }
        catch (Exception exception)
        {
            throw new FlinkException(
                $"Could not write timer service of {operatorName} to checkpoint state stream.", exception);
        }
        finally
        {
            try
            {
                output.Dispose();
            }
            catch (Exception closeException)
            {
                Log.LogWarning(
                    closeException,
                    "Could not close raw keyed operator state stream for {OperatorName}. This might have"
                        + " prevented deleting some state data.",
                    operatorName);
            }
        }
    }

    internal void RestoreStateForKeyGroup(Stream stream, int keyGroupIdx) =>
        new InternalTimerServiceSerializationProxy<TKey>(this, keyGroupIdx).Read(stream);

    // ---------------- Methods used ONLY IN TESTS ----------------

    [VisibleForTesting]
    public int NumProcessingTimeTimers() =>
        _timerServices.Values.Sum(timerService => timerService.NumProcessingTimeTimers());

    [VisibleForTesting]
    public int NumEventTimeTimers() =>
        _timerServices.Values.Sum(timerService => timerService.NumEventTimeTimers());
}
