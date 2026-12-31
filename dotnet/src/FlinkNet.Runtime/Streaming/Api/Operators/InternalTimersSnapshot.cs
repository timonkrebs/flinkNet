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

namespace FlinkNet.Streaming.Api.Operators;

/// <summary>
/// Any <see cref="InternalTimersSnapshot{TKey, TNamespace}"/>.
///
/// <para>PORT NOTE: stands in for Java's <c>InternalTimersSnapshot&lt;?, ?&gt;</c>.</para>
/// </summary>
public abstract class InternalTimersSnapshot
{
    private protected InternalTimersSnapshot()
    {
    }

    /// <summary>Returns the service to which these timers belong. It is created if it does not exist
    /// yet.</summary>
    internal abstract InternalTimerServiceImpl RegisterOrGetTimerService<TManagerKey>(
        InternalTimeServiceManagerImpl<TManagerKey> manager, string name);
}

/// <summary>A snapshot of internal timers, containing event and processing timers and the serializers to use
/// to write / read them.</summary>
/// <param name="keySerializerSnapshot">The snapshot of the serializer for the keys</param>
/// <param name="namespaceSerializerSnapshot">The snapshot of the serializer for the namespaces</param>
/// <param name="eventTimeTimers">The timers of event time</param>
/// <param name="processingTimeTimers">The timers of processing time</param>
/// <typeparam name="TKey">Type of the keys to which timers are scoped.</typeparam>
/// <typeparam name="TNamespace">Type of the namespace to which timers are scoped.</typeparam>
public sealed class InternalTimersSnapshot<TKey, TNamespace>(
    TypeSerializerSnapshot<TKey> keySerializerSnapshot,
    TypeSerializerSnapshot<TNamespace> namespaceSerializerSnapshot,
    IReadOnlyCollection<TimerHeapInternalTimer<TKey, TNamespace>> eventTimeTimers,
    IReadOnlyCollection<TimerHeapInternalTimer<TKey, TNamespace>> processingTimeTimers)
    : InternalTimersSnapshot
{
    public TypeSerializerSnapshot<TKey> KeySerializerSnapshot { get; } = keySerializerSnapshot;

    public TypeSerializerSnapshot<TNamespace> NamespaceSerializerSnapshot { get; } =
        namespaceSerializerSnapshot;

    public IReadOnlyCollection<TimerHeapInternalTimer<TKey, TNamespace>> EventTimeTimers { get; } =
        eventTimeTimers;

    public IReadOnlyCollection<TimerHeapInternalTimer<TKey, TNamespace>> ProcessingTimeTimers { get; } =
        processingTimeTimers;

    /// <inheritdoc/>
    internal override InternalTimerServiceImpl RegisterOrGetTimerService<TManagerKey>(
        InternalTimeServiceManagerImpl<TManagerKey> manager, string name) =>
        manager is InternalTimeServiceManagerImpl<TKey> managerForKey
            ? managerForKey.RegisterOrGetTimerService(
                name,
                new TimerSerializer<TKey, TNamespace>(
                    KeySerializerSnapshot.RestoreSerializer(),
                    NamespaceSerializerSnapshot.RestoreSerializer()))
            : throw InternalTimerServiceImpl.NewIncompatibleSerializerException("key");
}
