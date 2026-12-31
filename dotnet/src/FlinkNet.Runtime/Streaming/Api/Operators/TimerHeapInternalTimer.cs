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
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.State.Heap;
using FlinkNet.Util;

namespace FlinkNet.Streaming.Api.Operators;

/// <summary>Implementation of <see cref="IInternalTimer{TKey, TNamespace}"/> to use with a
/// <see cref="HeapPriorityQueueSet{T}"/>.</summary>
/// <typeparam name="TKey">Type of the keys to which timers are scoped.</typeparam>
/// <typeparam name="TNamespace">Type of the namespace to which timers are scoped.</typeparam>
[Internal]
public sealed class TimerHeapInternalTimer<TKey, TNamespace>
    : IInternalTimer<TKey, TNamespace>,
        IHeapPriorityQueueElement,
        IPriorityComparable<TimerHeapInternalTimer<TKey, TNamespace>>,
        INumericPriority,
        IEquatable<TimerHeapInternalTimer<TKey, TNamespace>>
{
    public TimerHeapInternalTimer(long timestamp, TKey key, TNamespace ns)
    {
        ArgumentNullException.ThrowIfNull(key);
        ArgumentNullException.ThrowIfNull(ns);
        Timestamp = timestamp;
        Key = key;
        Namespace = ns;
        KeyHashCode = ContentEqualityComparer<TKey>.Default.GetHashCode(key);
    }

    /// <inheritdoc/>
    public long Timestamp { get; }

    /// <inheritdoc/>
    public TKey Key { get; }

    /// <inheritdoc/>
    public TNamespace Namespace { get; }

    /// <summary>
    /// The hash code of the key.
    ///
    /// <para>PORT NOTE: it is stored, since .NET does not store the hash code of a string, in contrast to
    /// Java. It is needed for the key group of the timer and for its hash code.</para>
    /// </summary>
    public int KeyHashCode { get; }

    /// <summary>The current physical index of this timer when it is managed by a timer heap so that we can
    /// support fast deletes.</summary>
    public int InternalIndex { get; set; } = IHeapPriorityQueueElement.NotContained;

    public override bool Equals(object? obj) => Equals(obj as TimerHeapInternalTimer<TKey, TNamespace>);

    public bool Equals(TimerHeapInternalTimer<TKey, TNamespace>? other) =>
        ReferenceEquals(this, other)
            || (other is not null
                && Timestamp == other.Timestamp
                && KeyHashCode == other.KeyHashCode
                && ContentEqualityComparer<TKey>.Default.Equals(Key, other.Key)
                && ContentEqualityComparer<TNamespace>.Default.Equals(Namespace, other.Namespace));

    public override int GetHashCode()
    {
        int result = JavaPrimitives.HashCode(Timestamp);
        result = (31 * result) + KeyHashCode;
        return (31 * result) + ContentEqualityComparer<TNamespace>.Default.GetHashCode(Namespace);
    }

    public override string ToString() => $"Timer{{timestamp={Timestamp}, key={Key}, namespace={Namespace}}}";

    /// <inheritdoc/>
    long INumericPriority.Priority => Timestamp;

    /// <inheritdoc/>
    public int ComparePriorityTo(IInternalTimer other) => Timestamp.CompareTo(other.Timestamp);

    /// <inheritdoc/>
    public int ComparePriorityTo(TimerHeapInternalTimer<TKey, TNamespace> other) =>
        Timestamp.CompareTo(other.Timestamp);
}
