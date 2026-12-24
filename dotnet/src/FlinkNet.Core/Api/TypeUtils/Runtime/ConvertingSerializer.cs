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
using FlinkNet.Core.Memory;

namespace FlinkNet.Api.TypeUtils.Runtime;

/// <summary>
/// Serializes the values of a type with the serializer of another type, see
/// <see cref="TypeConversion"/>.
/// </summary>
/// <typeparam name="T">The type to serialize, for example <c>int?</c>.</typeparam>
/// <typeparam name="TSerialized">The type that it is serialized as, for example <c>int</c>.</typeparam>
internal sealed class ConvertingSerializer<T, TSerialized>(TypeSerializer<TSerialized> serializer)
    : TypeSerializer<T>
{
    // compiling the functions takes a while, so it is only done once per type
    private static readonly Func<T, TSerialized> ToSerialized = TypeConversion.Compile<T, TSerialized>();

    private static readonly Func<TSerialized, T> FromSerialized = TypeConversion.Compile<TSerialized, T>();

    // the same serializer, if it can also write and read null; else null
    private readonly NullSupportingSerializer<TSerialized>? _nullSupportingSerializer =
        serializer as NullSupportingSerializer<TSerialized>;

    internal override TypeSerializer WithoutConversion => serializer;

    public override bool IsImmutableType => serializer.IsImmutableType;

    public override TypeSerializer<T> Duplicate()
    {
        TypeSerializer<TSerialized> duplicate = serializer.Duplicate();
        return ReferenceEquals(duplicate, serializer)
            ? this
            : new ConvertingSerializer<T, TSerialized>(duplicate);
    }

    public override T CreateInstance() => FromSerialized(serializer.CreateInstance());

    /// <inheritdoc/>
    /// <remarks>Null stays null, even if the serializer of the other type cannot copy it.</remarks>
    public override T Copy(T from) =>
        from is null ? from : FromSerialized(serializer.Copy(ToSerialized(from)));

    public override T Copy(T from, T reuse) => Copy(from);

    public override int Length => serializer.Length;

    /// <inheritdoc/>
    /// <exception cref="ArgumentNullException">If the value is null, but the other serializer does not
    /// support null.</exception>
    public override void Serialize(T record, IDataOutputView target)
    {
        if (_nullSupportingSerializer is not null && record is null)
        {
            _nullSupportingSerializer.SerializeNull(target);
            return;
        }
        if (default(TSerialized) is not null)
        {
            ArgumentNullException.ThrowIfNull(record);
        }
        serializer.Serialize(ToSerialized(record), target);
    }

    public override T Deserialize(IDataInputView source)
    {
        if (_nullSupportingSerializer is null)
        {
            return FromSerialized(serializer.Deserialize(source));
        }
        return _nullSupportingSerializer.TryDeserialize(source, out TSerialized? value)
            ? FromSerialized(value)
            : default!;
    }

    public override T Deserialize(T reuse, IDataInputView source) => Deserialize(source);

    public override void Copy(IDataInputView source, IDataOutputView target) =>
        serializer.Copy(source, target);

    // --------------------------------------------------------------------------------------------

    public override bool Equals(object? obj) =>
        obj is ConvertingSerializer<T, TSerialized> other
            && WithoutConversion.Equals(other.WithoutConversion);

    public override int GetHashCode() => serializer.GetHashCode();

    public override TypeSerializerSnapshot<T> SnapshotConfiguration()
    {
        TypeSerializerSnapshot<TSerialized> snapshot = serializer.SnapshotConfiguration();
        return (TypeSerializerSnapshot<T>)Activator.CreateInstance(
            typeof(ConvertingSerializerSnapshot<,,>).MakeGenericType(
                typeof(T), typeof(TSerialized), snapshot.GetType()),
            snapshot)!;
    }
}
