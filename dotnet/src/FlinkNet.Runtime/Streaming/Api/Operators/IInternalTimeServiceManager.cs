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
using FlinkNet.Streaming.Api.Watermarks;
using FlinkNet.Streaming.Runtime.Tasks;

namespace FlinkNet.Streaming.Api.Operators;

/// <summary>
/// Any <see cref="IInternalTimeServiceManager{TKey}"/>.
///
/// <para>PORT NOTE: stands in for Java's <c>InternalTimeServiceManager&lt;?&gt;</c>.</para>
/// </summary>
[Internal]
public interface IInternalTimeServiceManager
{
    /// <summary>Advances the Watermark of all managed <see cref="IInternalTimerService{TNamespace}"/>s,
    /// potentially firing event time timers.</summary>
    void AdvanceWatermark(Watermark watermark);

    /// <summary>Try to <see cref="AdvanceWatermark"/>, but if <paramref name="shouldStopAdvancing"/> returns
    /// true, stop the advancement and return as soon as possible.</summary>
    /// <param name="watermark">The new watermark</param>
    /// <param name="shouldStopAdvancing">Returns true if firing timers should be interrupted.</param>
    /// <returns>true if <see cref="Watermark"/> has been fully processed, false otherwise.</returns>
    bool TryAdvanceWatermark(Watermark watermark, Func<bool> shouldStopAdvancing);

    /// <summary>
    /// Snapshots the timers to raw keyed state.
    ///
    /// <para><b>TODO:</b> This can be removed once heap-based timers are integrated with RocksDB incremental
    /// snapshots.</para>
    /// </summary>
    void SnapshotToRawKeyedState(
        KeyedStateCheckpointOutputStream stateCheckpointOutputStream, string operatorName);

    /// <summary>A provider pattern for creating an instance of a
    /// <see cref="IInternalTimeServiceManager{TKey}"/>. Allows substituting the manager that will be used at
    /// the runtime.</summary>
    public interface IProvider
    {
        IInternalTimeServiceManager<TKey> Create<TKey>(
            TaskIOMetricGroup taskIOMetricGroup,
            IPriorityQueueSetFactory factory,
            KeyGroupRange keyGroupRange,
            IKeyContext<TKey> keyContext,
            IProcessingTimeService processingTimeService,
            IEnumerable<KeyGroupStatePartitionStreamProvider> rawKeyedStates,
            IStreamTaskCancellationContext cancellationContext);
    }
}

/// <summary>
/// An entity keeping all the time-related services.
///
/// <para><b>NOTE:</b> These services are only available to keyed operators.</para>
/// </summary>
/// <typeparam name="TKey">The type of keys used for the timers and the registry.</typeparam>
[Internal]
public interface IInternalTimeServiceManager<TKey> : IInternalTimeServiceManager
{
    /// <summary>
    /// Creates an <see cref="IInternalTimerService{TNamespace}"/> for handling a group of timers identified
    /// by the given <paramref name="name"/>. The timers are scoped to a key and namespace.
    ///
    /// <para>When a timer fires the given <see cref="ITriggerable{TKey, TNamespace}"/> will be
    /// invoked.</para>
    /// </summary>
    IInternalTimerService<TNamespace> GetInternalTimerService<TNamespace>(
        string name,
        TypeSerializer<TKey> keySerializer,
        TypeSerializer<TNamespace> namespaceSerializer,
        ITriggerable<TKey, TNamespace> triggerable);
}
