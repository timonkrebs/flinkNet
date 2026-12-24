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
using FlinkNet.Core.Memory;
using FlinkNet.Util;

namespace FlinkNet.Api.Common.TypeUtils.Base;

/// <summary>
/// A serializer for sets. The serializer relies on an element serializer for the serialization of the
/// set's elements.
///
/// <para>The serialization format for the set is as follows: four bytes for the length of the set,
/// followed by the serialized representation of each element. To allow null values, each value is
/// prefixed by a null marker.</para>
///
/// <para>PORT NOTE: a non-nullable value type (e.g. <c>int</c> where Java has <c>Integer</c>) cannot hold
/// a null element, so reading one fails instead of fabricating <c>default(T)</c>. Use a nullable value
/// type (<c>int?</c>) for such data. The sets compare elements like Java's <c>HashSet</c>
/// (<see cref="JavaEqualityComparer{T}"/>), so the elements -0.0 and 0.0 stay distinct.</para>
/// </summary>
/// <typeparam name="T">The type of element in the set.</typeparam>
[Internal]
public sealed class SetSerializer<T> : TypeSerializer<ISet<T>>
{
    /// <summary>The serializer for the elements of the set.</summary>
    private readonly TypeSerializer<T> _elementSerializer;

    /// <summary>
    /// Creates a set serializer that uses the given serializer to serialize the set's elements.
    /// </summary>
    /// <param name="elementSerializer">The serializer for the elements of the set</param>
    public SetSerializer(TypeSerializer<T> elementSerializer)
    {
        ArgumentNullException.ThrowIfNull(elementSerializer);
        _elementSerializer = elementSerializer;
    }

    // ------------------------------------------------------------------------
    //  SetSerializer specific properties
    // ------------------------------------------------------------------------

    /// <summary>Gets the serializer for the elements of the set.</summary>
    public TypeSerializer<T> ElementSerializer => _elementSerializer;

    // ------------------------------------------------------------------------
    //  Type Serializer implementation
    // ------------------------------------------------------------------------

    public override bool IsImmutableType => false;

    public override TypeSerializer<ISet<T>> Duplicate()
    {
        TypeSerializer<T> duplicateElement = _elementSerializer.Duplicate();
        return ReferenceEquals(duplicateElement, _elementSerializer)
            ? this
            : new SetSerializer<T>(duplicateElement);
    }

    public override ISet<T> CreateInstance() => CreateSet(0);

    private static HashSet<T> CreateSet(int size) => new(size, JavaEqualityComparer<T>.Default);

    public override ISet<T> Copy(ISet<T> from)
    {
        ArgumentNullException.ThrowIfNull(from);
        HashSet<T> newSet = CreateSet(from.Count);
        foreach (T element in from)
        {
            newSet.Add(element is null ? element : _elementSerializer.Copy(element));
        }
        return newSet;
    }

    public override ISet<T> Copy(ISet<T> from, ISet<T> reuse) => Copy(from);

    public override int Length => -1; // var length

    public override void Serialize(ISet<T> record, IDataOutputView target)
    {
        ArgumentNullException.ThrowIfNull(record);
        target.WriteInt(record.Count);
        foreach (T element in record)
        {
            if (element is null)
            {
                target.WriteBoolean(true);
            }
            else
            {
                target.WriteBoolean(false);
                _elementSerializer.Serialize(element, target);
            }
        }
    }

    public override ISet<T> Deserialize(IDataInputView source)
    {
        int size = source.ReadInt();
        HashSet<T> set = CreateSet(size);
        for (int i = 0; i < size; i++)
        {
            bool isNull = source.ReadBoolean();
            if (isNull && default(T) is not null)
            {
                throw new IOException(
                    "The serialized set contains a null element, which the non-nullable element type "
                        + typeof(T) + " cannot represent; use a nullable element type instead.");
            }
            set.Add(isNull ? default! : _elementSerializer.Deserialize(source));
        }
        return set;
    }

    public override ISet<T> Deserialize(ISet<T> reuse, IDataInputView source) => Deserialize(source);

    public override void Copy(IDataInputView source, IDataOutputView target)
    {
        // copy number of elements
        int num = source.ReadInt();
        target.WriteInt(num);
        for (int i = 0; i < num; i++)
        {
            bool isNull = source.ReadBoolean();
            target.WriteBoolean(isNull);
            if (!isNull)
            {
                _elementSerializer.Copy(source, target);
            }
        }
    }

    // --------------------------------------------------------------------

    public override bool Equals(object? obj) =>
        obj is SetSerializer<T> other && _elementSerializer.Equals(other._elementSerializer);

    public override int GetHashCode() => _elementSerializer.GetHashCode();

    public override TypeSerializerSnapshot<ISet<T>> SnapshotConfiguration() =>
        new SetSerializerSnapshot<T>(this);
}
