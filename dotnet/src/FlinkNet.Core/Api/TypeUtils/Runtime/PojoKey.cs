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
using System.Reflection;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Core.Memory;
using FlinkNet.Types;

namespace FlinkNet.Api.TypeUtils.Runtime;

/// <summary>A key field of a <see cref="PojoComparator{T}"/>.</summary>
/// <typeparam name="T">The type of the POJO.</typeparam>
/// <typeparam name="TKey">The type that the comparator works on.</typeparam>
internal sealed class PojoKey<T, TKey>(FieldInfo field, TypeComparator<TKey> comparator) : KeyField<T>
    where T : class
{
    private readonly TypeComparator<TKey> _comparator = comparator;

    private readonly PojoFieldAccessor<T, TKey> _field = PojoFieldAccessor<T, TKey>.ForField(field);

    public override TypeComparator Comparator => _comparator;

    public override KeyField<T> Duplicate() => new PojoKey<T, TKey>(field, _comparator.Duplicate());

    public override int Hash(T record) => _comparator.Hash(GetKey(record));

    public override void SetReference(T toCompare) => _comparator.SetReference(GetKey(toCompare));

    public override bool EqualToReference(T candidate) =>
        _comparator.EqualToReference(GetKey(candidate));

    public override int CompareToReference(KeyField<T> referencedKey) =>
        _comparator.CompareToReference(((PojoKey<T, TKey>)referencedKey)._comparator);

    public override int Compare(T first, T second) => _comparator.Compare(GetKey(first), GetKey(second));

    public override void PutNormalizedKey(T record, MemorySegment target, int offset, int numBytes) =>
        _comparator.PutNormalizedKey(GetKey(record), target, offset, numBytes);

    public override int ExtractKeys(object record, object?[] target, int index)
    {
        object? key = TryGetKey((T)record, out TKey? value) ? value : null;
        return _comparator.ExtractKeys(key!, target, index);
    }

    private TKey GetKey(T record)
    {
        if (!TryGetKey(record, out TKey? key))
        {
            ThrowNullKey();
        }
        return key;
    }

    /// <summary>Reads the key.</summary>
    /// <returns>Whether the key is not null.</returns>
    private bool TryGetKey(T record, [MaybeNullWhen(false)] out TKey key)
    {
        if (record is null)
        {
            ThrowNullRecord();
        }
        return _field.TryGet(record, out key);
    }

    [DoesNotReturn]
    private void ThrowNullKey() =>
        throw new NullKeyFieldException(
            $"Field '{PojoFieldUtils.GetName(field)}' of {field.DeclaringType} is null, but expected to"
                + " hold a key.");

    [DoesNotReturn]
    private void ThrowNullRecord() =>
        throw new NullKeyFieldException(
            $"Unable to access field '{PojoFieldUtils.GetName(field)}' of {field.DeclaringType} on object"
                + " null.");
}
