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

using System.Diagnostics.CodeAnalysis;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Core.Memory;
using FlinkNet.Types;
using Tuple = FlinkNet.Api.Tuples.Tuple;

namespace FlinkNet.Api.TypeUtils.Runtime;

/// <summary>
/// A key field of a <see cref="TupleComparator{T}"/>: its position in the tuple and its comparator.
///
/// <para>PORT NOTE: has no counterpart in Java, where the tuple comparator passes the fields to raw
/// comparators. In .NET, that would box every key that is a value type. This class knows the type
/// of its key instead.</para>
/// </summary>
/// <typeparam name="T">The tuple type.</typeparam>
internal abstract class TupleKey<T>(int position)
    where T : Tuple
{
    public int Position { get; } = position;

    public abstract TypeComparator Comparator { get; }

    public abstract int Hash(T record);

    public abstract void SetReference(T toCompare);

    public abstract bool EqualToReference(T candidate);

    public abstract int CompareToReference(TupleKey<T> referencedKey);

    public abstract int Compare(T first, T second);

    public abstract void PutNormalizedKey(T record, MemorySegment target, int offset, int numBytes);
}

/// <inheritdoc/>
/// <typeparam name="T">The tuple type.</typeparam>
/// <typeparam name="TKey">The type that the comparator works on.</typeparam>
internal sealed class TupleKey<T, TKey>(int position, TypeComparator<TKey> comparator)
    : TupleKey<T>(position)
    where T : Tuple
{
    private readonly TypeComparator<TKey> _comparator = comparator;

    private readonly TupleFieldAccessor<T, TKey> _field = TupleFieldAccessor<T, TKey>.ForField(position);

    public override TypeComparator Comparator => _comparator;

    public override int Hash(T record) => _comparator.Hash(GetKey(record));

    public override void SetReference(T toCompare) => _comparator.SetReference(GetKey(toCompare));

    public override bool EqualToReference(T candidate) =>
        _comparator.EqualToReference(GetKey(candidate));

    public override int CompareToReference(TupleKey<T> referencedKey) =>
        _comparator.CompareToReference(((TupleKey<T, TKey>)referencedKey)._comparator);

    public override int Compare(T first, T second) => _comparator.Compare(GetKey(first), GetKey(second));

    public override void PutNormalizedKey(T record, MemorySegment target, int offset, int numBytes) =>
        _comparator.PutNormalizedKey(GetKey(record), target, offset, numBytes);

    private TKey GetKey(T record)
    {
        ArgumentNullException.ThrowIfNull(record);
        if (!_field.TryGet(record, out TKey? key))
        {
            ThrowMissingKey(record);
        }
        return key;
    }

    [DoesNotReturn]
    private void ThrowMissingKey(T record)
    {
        if ((uint)Position >= (uint)record.Arity)
        {
            throw new KeyFieldOutOfBoundsException(Position);
        }
        throw new NullKeyFieldException(Position);
    }
}
