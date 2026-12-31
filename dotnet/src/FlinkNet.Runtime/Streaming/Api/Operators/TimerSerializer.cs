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
using FlinkNet.Util;

namespace FlinkNet.Streaming.Api.Operators;

/// <summary>A serializer for <see cref="TimerHeapInternalTimer{TKey, TNamespace}"/> objects that produces a
/// serialization format that is lexicographically aligned the priority of the timers.</summary>
/// <typeparam name="TKey">type of the timer key.</typeparam>
/// <typeparam name="TNamespace">type of the timer namespace.</typeparam>
[Internal]
public class TimerSerializer<TKey, TNamespace> : TypeSerializer<TimerHeapInternalTimer<TKey, TNamespace>>
{
    public TimerSerializer(TypeSerializer<TKey> keySerializer, TypeSerializer<TNamespace> namespaceSerializer)
    {
        ArgumentNullException.ThrowIfNull(keySerializer);
        ArgumentNullException.ThrowIfNull(namespaceSerializer);
        KeySerializer = keySerializer;
        NamespaceSerializer = namespaceSerializer;
        Length = keySerializer.Length >= 0 && namespaceSerializer.Length >= 0
            ? sizeof(long) + keySerializer.Length + namespaceSerializer.Length
            : -1;
        IsImmutableType = keySerializer.IsImmutableType && namespaceSerializer.IsImmutableType;
    }

    /// <summary>Serializer for the key.</summary>
    public TypeSerializer<TKey> KeySerializer { get; }

    /// <summary>Serializer for the namespace.</summary>
    public TypeSerializer<TNamespace> NamespaceSerializer { get; }

    /// <summary>The bytes written for one timer, or -1 if variable size.</summary>
    public override int Length { get; }

    /// <summary>True iff the serialized type (and composite objects) are immutable.</summary>
    public override bool IsImmutableType { get; }

    public override TimerSerializer<TKey, TNamespace> Duplicate()
    {
        TypeSerializer<TKey> keySerializerDuplicate = KeySerializer.Duplicate();
        TypeSerializer<TNamespace> namespaceSerializerDuplicate = NamespaceSerializer.Duplicate();
        return ReferenceEquals(keySerializerDuplicate, KeySerializer)
            && ReferenceEquals(namespaceSerializerDuplicate, NamespaceSerializer)
            // all delegate serializers seem stateless, so this is also stateless.
            ? this
            // at least one delegate serializer seems to be stateful, so we return a new instance.
            : new TimerSerializer<TKey, TNamespace>(keySerializerDuplicate, namespaceSerializerDuplicate);
    }

    public override TimerHeapInternalTimer<TKey, TNamespace> CreateInstance() =>
        new(0L, KeySerializer.CreateInstance(), NamespaceSerializer.CreateInstance());

    public override TimerHeapInternalTimer<TKey, TNamespace> Copy(
        TimerHeapInternalTimer<TKey, TNamespace> from) =>
        IsImmutableType
            ? new(from.Timestamp, from.Key, from.Namespace)
            : new(from.Timestamp, KeySerializer.Copy(from.Key), NamespaceSerializer.Copy(from.Namespace));

    public override TimerHeapInternalTimer<TKey, TNamespace> Copy(
        TimerHeapInternalTimer<TKey, TNamespace> from, TimerHeapInternalTimer<TKey, TNamespace> reuse) =>
        Copy(from);

    public override void Serialize(TimerHeapInternalTimer<TKey, TNamespace> record, IDataOutputView target)
    {
        target.WriteLong(MathUtils.FlipSignBit(record.Timestamp));
        KeySerializer.Serialize(record.Key, target);
        NamespaceSerializer.Serialize(record.Namespace, target);
    }

    public override TimerHeapInternalTimer<TKey, TNamespace> Deserialize(IDataInputView source)
    {
        long timestamp = MathUtils.FlipSignBit(source.ReadLong());
        TKey key = KeySerializer.Deserialize(source);
        TNamespace ns = NamespaceSerializer.Deserialize(source);
        return new TimerHeapInternalTimer<TKey, TNamespace>(timestamp, key, ns);
    }

    public override TimerHeapInternalTimer<TKey, TNamespace> Deserialize(
        TimerHeapInternalTimer<TKey, TNamespace> reuse, IDataInputView source) => Deserialize(source);

    public override void Copy(IDataInputView source, IDataOutputView target)
    {
        target.WriteLong(source.ReadLong());
        KeySerializer.Copy(source, target);
        NamespaceSerializer.Copy(source, target);
    }

    public override bool Equals(object? obj) =>
        ReferenceEquals(this, obj)
            || (obj is TimerSerializer<TKey, TNamespace> that
                && that.GetType() == GetType()
                && KeySerializer.Equals(that.KeySerializer)
                && NamespaceSerializer.Equals(that.NamespaceSerializer));

    public override int GetHashCode() => HashCode.Combine(KeySerializer, NamespaceSerializer);

    public override TimerSerializerSnapshot<TKey, TNamespace> SnapshotConfiguration() => new(this);
}
