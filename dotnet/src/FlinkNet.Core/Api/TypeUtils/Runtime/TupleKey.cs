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
internal abstract class TupleKey(int position)
{
    public int Position { get; } = position;

    public abstract TypeComparator Comparator { get; }

    public abstract int Hash(Tuple record);

    public abstract void SetReference(Tuple toCompare);

    public abstract bool EqualToReference(Tuple candidate);

    public abstract int CompareToReference(TupleKey referencedKey);

    public abstract int Compare(Tuple first, Tuple second);

    public abstract void PutNormalizedKey(Tuple record, MemorySegment target, int offset, int numBytes);
}

/// <inheritdoc/>
/// <typeparam name="TKey">The type that the comparator works on.</typeparam>
internal sealed class TupleKey<TKey>(int position, TypeComparator<TKey> comparator) : TupleKey(position)
{
    private readonly TypeComparator<TKey> _comparator = comparator;

    public override TypeComparator Comparator => _comparator;

    public override int Hash(Tuple record) => _comparator.Hash(GetKey(record));

    public override void SetReference(Tuple toCompare) => _comparator.SetReference(GetKey(toCompare));

    public override bool EqualToReference(Tuple candidate) =>
        _comparator.EqualToReference(GetKey(candidate));

    public override int CompareToReference(TupleKey referencedKey) =>
        _comparator.CompareToReference(((TupleKey<TKey>)referencedKey)._comparator);

    public override int Compare(Tuple first, Tuple second) =>
        _comparator.Compare(GetKey(first), GetKey(second));

    public override void PutNormalizedKey(
        Tuple record, MemorySegment target, int offset, int numBytes) =>
        _comparator.PutNormalizedKey(GetKey(record), target, offset, numBytes);

    private TKey GetKey(Tuple record)
    {
        ArgumentNullException.ThrowIfNull(record);
        try
        {
            return record.GetFieldNotNull<TKey>(Position);
        }
        catch (Exception e) when (e is NullFieldException or NullReferenceException)
        {
            // a NullReferenceException if the key is a value type, but the field is nullable
            throw new NullKeyFieldException(Position);
        }
        catch (IndexOutOfRangeException e)
        {
            throw new KeyFieldOutOfBoundsException(Position, e);
        }
    }
}
