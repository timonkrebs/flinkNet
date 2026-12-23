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
using FlinkNet.Types;
using Tuple = FlinkNet.Api.Tuples.Tuple;

namespace FlinkNet.Api.TypeUtils.Runtime;

/// <summary>
/// Comparator for Flink tuples. The key fields are compared one after the other, each with its own
/// comparator, until a field decides.
///
/// <para>PORT NOTE: Java's <c>TupleComparatorBase</c>/<c>TupleComparator</c> pair is merged. Java
/// also wraps the loops over the keys in try blocks and so reports an error inside the comparator
/// of a field as a null or missing key. Here, only reading a key reports these.</para>
/// </summary>
/// <typeparam name="T">The tuple type.</typeparam>
[Internal]
public sealed class TupleComparator<T> : CompositeTypeComparator<T>
    where T : Tuple
{
    // the key fields, in the order in which they are compared
    private readonly TupleKey[] _keys;

    // serializers to deserialize the first n fields for comparison
    private readonly TypeSerializer<object?>[] _serializers;

    // cache for the deserialized field objects
    private object?[]? _deserializedFields1;

    private object?[]? _deserializedFields2;

    // the lengths of the leading keys that make up the normalized key
    private readonly int[] _normalizedKeyLengths;

    // whether the normalized key lacks a part of the keys, even at its full length
    private readonly bool _isNormalizedKeyIncomplete;

    /// <param name="keyPositions">The positions of the key fields, in the order in which they are
    /// compared.</param>
    /// <param name="comparators">The comparators of the key fields, in the same order.</param>
    /// <param name="serializers">The serializers of the first fields of the tuple, at least up to
    /// the last key field.</param>
    public TupleComparator(int[] keyPositions, TypeComparator[] comparators, TypeSerializer[] serializers)
    {
        if (keyPositions.Length != comparators.Length)
        {
            throw new ArgumentException(
                $"The number of key positions ({keyPositions.Length}) does not match the number of "
                    + $"comparators ({comparators.Length}).");
        }
        _keys = comparators.Zip(keyPositions, (comparator, pos) => comparator.CreateTupleKey(pos)).ToArray();
        _serializers = Array.ConvertAll(serializers, ObjectSerializerAdapter.Wrap);

        // set up auxiliary fields for normalized key support
        var normalizedKeyLengths = new List<int>(comparators.Length);
        int numCompleteKeys = 0;
        foreach (TypeComparator k in comparators)
        {
            // as long as the leading keys support normalized keys, we can build up the composite
            // key; the first comparator decides whether we need to invert the key direction, and a
            // successor that does not agree cannot be part of the normalized key
            if (!k.SupportsNormalizedKey
                || (normalizedKeyLengths.Count > 0 && k.InvertNormalizedKey != InvertNormalizedKey))
            {
                break;
            }
            InvertNormalizedKey = k.InvertNormalizedKey;

            int len = k.NormalizeKeyLen;
            if (len < 0)
            {
                throw new ArgumentException(
                    $"Comparator {k.GetType()} specifies an invalid length for the normalized key: {len}");
            }
            normalizedKeyLengths.Add(len);

            if (len > int.MaxValue - NormalizeKeyLen)
            {
                // overflow, which means we are out of budget for normalized key space anyways
                NormalizeKeyLen = int.MaxValue;
                break;
            }
            NormalizeKeyLen += len;

            // PORT NOTE: Java goes on with the next key even if the normalized key of this one does
            // not decide its order, as for a BigDecimal. The normalized key of the tuple then sorts
            // wrongly, or is not reported as a prefix.
            if (k.IsNormalizedKeyPrefixOnly(len))
            {
                break;
            }
            numCompleteKeys++;
        }
        _normalizedKeyLengths = normalizedKeyLengths.ToArray();
        _isNormalizedKeyIncomplete = numCompleteKeys < comparators.Length;
    }

    private TupleComparator(TupleComparator<T> toClone)
    {
        _keys = Array.ConvertAll(
            toClone._keys, key => key.Comparator.Duplicate().CreateTupleKey(key.Position));
        _serializers = Array.ConvertAll(toClone._serializers, serializer => serializer.Duplicate());

        _normalizedKeyLengths = toClone._normalizedKeyLengths;
        _isNormalizedKeyIncomplete = toClone._isNormalizedKeyIncomplete;
        NormalizeKeyLen = toClone.NormalizeKeyLen;
        InvertNormalizedKey = toClone.InvertNormalizedKey;
    }

    // --------------------------------------------------------------------------------------------
    //  Comparator Methods
    // --------------------------------------------------------------------------------------------

    public override void GetFlatComparator(List<TypeComparator> flatComparators)
    {
        foreach (TupleKey key in _keys)
        {
            flatComparators.AddRange(key.Comparator.GetFlatComparators());
        }
    }

    public override int Hash(T record)
    {
        int code = _keys[0].Hash(record);
        for (int i = 1; i < _keys.Length; i++)
        {
            // salt code with (i % HashSalt.Length)-th salt component
            code = unchecked(code * TupleComparator.HashSalt[i & 0x1F]);
            code = unchecked(code + _keys[i].Hash(record));
        }
        return code;
    }

    public override void SetReference(T toCompare)
    {
        foreach (TupleKey key in _keys)
        {
            key.SetReference(toCompare);
        }
    }

    public override bool EqualToReference(T candidate)
    {
        foreach (TupleKey key in _keys)
        {
            if (!key.EqualToReference(candidate))
            {
                return false;
            }
        }
        return true;
    }

    public override int CompareToReference(TypeComparator<T> referencedComparator)
    {
        TupleKey[] otherKeys = ((TupleComparator<T>)referencedComparator)._keys;
        for (int i = 0; i < _keys.Length; i++)
        {
            int cmp = _keys[i].CompareToReference(otherKeys[i]);
            if (cmp != 0)
            {
                return cmp;
            }
        }
        return 0;
    }

    public override int Compare(T first, T second)
    {
        foreach (TupleKey key in _keys)
        {
            int cmp = key.Compare(first, second);
            if (cmp != 0)
            {
                return cmp;
            }
        }
        return 0;
    }

    public override int CompareSerialized(IDataInputView firstSource, IDataInputView secondSource)
    {
        object?[] firstFields = _deserializedFields1 ??= CreateFieldInstances();
        object?[] secondFields = _deserializedFields2 ??= CreateFieldInstances();

        for (int i = 0; i < _serializers.Length; i++)
        {
            firstFields[i] = _serializers[i].Deserialize(firstFields[i], firstSource);
            secondFields[i] = _serializers[i].Deserialize(secondFields[i], secondSource);
        }

        foreach (TupleKey key in _keys)
        {
            int cmp = key.Comparator.UntypedCompare(
                GetKey(firstFields, key.Position), GetKey(secondFields, key.Position));
            if (cmp != 0)
            {
                return cmp;
            }
        }
        return 0;
    }

    private object?[] CreateFieldInstances() =>
        Array.ConvertAll(_serializers, serializer => serializer.CreateInstance());

    private static object GetKey(object?[] fields, int position)
    {
        if ((uint)position >= (uint)fields.Length)
        {
            throw new KeyFieldOutOfBoundsException(position);
        }
        return fields[position] ?? throw new NullKeyFieldException(position);
    }

    public override bool SupportsNormalizedKey => _normalizedKeyLengths.Length > 0;

    public override int NormalizeKeyLen { get; }

    public override bool IsNormalizedKeyPrefixOnly(int keyBytes) =>
        _isNormalizedKeyIncomplete || NormalizeKeyLen == int.MaxValue || NormalizeKeyLen > keyBytes;

    public override void PutNormalizedKey(T record, MemorySegment target, int offset, int numBytes)
    {
        for (int i = 0; i < _normalizedKeyLengths.Length && numBytes > 0; i++)
        {
            int len = Math.Min(numBytes, _normalizedKeyLengths[i]);
            _keys[i].PutNormalizedKey(record, target, offset, len);
            numBytes -= len;
            offset += len;
        }
    }

    public override bool InvertNormalizedKey { get; }

    public override bool SupportsSerializationWithKeyNormalization => false;

    public override void WriteWithKeyNormalization(T record, IDataOutputView target) =>
        throw new NotSupportedException();

    public override T ReadWithKeyDenormalization(T reuse, IDataInputView source) =>
        throw new NotSupportedException();

    public override int ExtractKeys(object record, object?[] target, int index)
    {
        int localIndex = index;
        foreach (TupleKey key in _keys)
        {
            // unlike the methods above, this one accepts null keys
            object? field = ((Tuple)record).GetField<object>(key.Position);
            localIndex += key.Comparator.ExtractKeys(field!, target, localIndex);
        }
        return localIndex - index;
    }

    public override TypeComparator<T> Duplicate() => new TupleComparator<T>(this);
}

/// <summary>The constants of <see cref="TupleComparator{T}"/>.</summary>
internal static class TupleComparator
{
    /// <summary>
    /// A sequence of prime numbers to be used for salting the computed hash values. Based on some
    /// empirical evidence, we are using a 32-element subsequence of the OEIS sequence #A068652
    /// (numbers such that every cyclic permutation is a prime).
    /// </summary>
    /// <seealso href="http://en.wikipedia.org/wiki/List_of_prime_numbers"/>
    /// <seealso href="http://oeis.org/A068652"/>
    public static ReadOnlySpan<int> HashSalt =>
    [
        73, 79, 97, 113, 131, 197, 199, 311,
        337, 373, 719, 733, 919, 971, 991, 1193,
        1931, 3119, 3779, 7793, 7937, 9311, 9377, 11939,
        19391, 19937, 37199, 39119, 71993, 91193, 93719, 93911,
    ];
}
