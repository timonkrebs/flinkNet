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
using FlinkNet.Core.Memory;

namespace FlinkNet.Runtime.State.Ttl;

/// <summary>
/// Serializer for user state value with TTL. Visibility is public for usage with external tools.
///
/// <para>Java's version extends the class <c>CompositeSerializer</c>, which reads and writes the fields as
/// objects.</para>
/// </summary>
/// <typeparam name="T">Type of the user value.</typeparam>
public sealed class TtlSerializer<T> : TypeSerializer<TtlValue<T>>
{
    /// <summary>Creates a serializer.</summary>
    /// <param name="timestampSerializer">The serializer of the timestamp.</param>
    /// <param name="userValueSerializer">The serializer of the user value.</param>
    public TtlSerializer(TypeSerializer<long> timestampSerializer, TypeSerializer<T> userValueSerializer)
    {
        ArgumentNullException.ThrowIfNull(timestampSerializer);
        ArgumentNullException.ThrowIfNull(userValueSerializer);
        TimestampSerializer = timestampSerializer;
        ValueSerializer = userValueSerializer;
    }

    /// <summary>The serializer of the timestamp.</summary>
    public TypeSerializer<long> TimestampSerializer { get; }

    /// <summary>The serializer of the user value.</summary>
    public TypeSerializer<T> ValueSerializer { get; }

    public override bool IsImmutableType => ValueSerializer.IsImmutableType;

    public override TypeSerializer<TtlValue<T>> Duplicate()
    {
        TypeSerializer<long> timestampSerializer = TimestampSerializer.Duplicate();
        TypeSerializer<T> valueSerializer = ValueSerializer.Duplicate();
        return timestampSerializer == TimestampSerializer && valueSerializer == ValueSerializer
            ? this
            : new TtlSerializer<T>(timestampSerializer, valueSerializer);
    }

    public override TtlValue<T> CreateInstance() =>
        new(ValueSerializer.CreateInstance(), TimestampSerializer.CreateInstance());

    public override TtlValue<T> Copy(TtlValue<T> from) =>
        ValueSerializer.IsImmutableType
            ? from
            : new TtlValue<T>(ValueSerializer.Copy(from.UserValue), from.LastAccessTimestamp);

    public override TtlValue<T> Copy(TtlValue<T> from, TtlValue<T> reuse) => Copy(from);

    public override int Length =>
        TimestampSerializer.Length >= 0 && ValueSerializer.Length >= 0
            ? TimestampSerializer.Length + ValueSerializer.Length
            : -1;

    public override void Serialize(TtlValue<T> record, IDataOutputView target)
    {
        TimestampSerializer.Serialize(record.LastAccessTimestamp, target);
        ValueSerializer.Serialize(record.UserValue, target);
    }

    public override TtlValue<T> Deserialize(IDataInputView source)
    {
        long timestamp = TimestampSerializer.Deserialize(source);
        return new TtlValue<T>(ValueSerializer.Deserialize(source), timestamp);
    }

    public override TtlValue<T> Deserialize(TtlValue<T> reuse, IDataInputView source) => Deserialize(source);

    public override void Copy(IDataInputView source, IDataOutputView target)
    {
        TimestampSerializer.Copy(source, target);
        ValueSerializer.Copy(source, target);
    }

    public override bool Equals(object? obj) =>
        obj is TtlSerializer<T> other
            && TimestampSerializer.Equals(other.TimestampSerializer)
            && ValueSerializer.Equals(other.ValueSerializer);

    public override int GetHashCode() => HashCode.Combine(TimestampSerializer, ValueSerializer);

    public override TypeSerializerSnapshot<TtlValue<T>> SnapshotConfiguration() =>
        new TtlSerializerSnapshot<T>(this);
}

/// <summary>Any <see cref="TtlSerializerSnapshot{T}"/>.</summary>
internal interface ITtlSerializerSnapshot
{
    /// <summary>The snapshot of the serializer of the user value.</summary>
    TypeSerializerSnapshot UntypedValueSerializerSnapshot { get; }
}

/// <summary>A <see cref="TypeSerializerSnapshot{T}"/> for <see cref="TtlSerializer{T}"/>.</summary>
/// <typeparam name="T">Type of the user value.</typeparam>
public sealed class TtlSerializerSnapshot<T>
    : CompositeTypeSerializerSnapshot<TtlValue<T>, TtlSerializer<T>>, ITtlSerializerSnapshot
{
    private const int SnapshotVersion = 2;

    /// <summary>Constructor for read instantiation.</summary>
    public TtlSerializerSnapshot()
    {
    }

    internal TtlSerializerSnapshot(TtlSerializer<T> serializerInstance)
        : base(serializerInstance)
    {
    }

    /// <summary>The snapshot of the serializer of the user value.</summary>
    public TypeSerializerSnapshot<T> ValueSerializerSnapshot =>
        (TypeSerializerSnapshot<T>)GetNestedSerializerSnapshots()[1];

    TypeSerializerSnapshot ITtlSerializerSnapshot.UntypedValueSerializerSnapshot => ValueSerializerSnapshot;

    protected override int CurrentOuterSnapshotVersion => SnapshotVersion;

    protected override TypeSerializer[] GetNestedSerializers(TtlSerializer<T> outerSerializer) =>
        [outerSerializer.TimestampSerializer, outerSerializer.ValueSerializer];

    protected override TtlSerializer<T> CreateOuterSerializerWithNestedSerializers(
        TypeSerializer[] nestedSerializers) =>
        new((TypeSerializer<long>)nestedSerializers[0], (TypeSerializer<T>)nestedSerializers[1]);
}
