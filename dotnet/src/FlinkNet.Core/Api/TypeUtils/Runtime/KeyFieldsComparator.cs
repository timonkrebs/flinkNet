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

using System.Globalization;
using FlinkNet.Annotations;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Core.Memory;

namespace FlinkNet.Api.TypeUtils.Runtime;

/// <summary>
/// Base class for comparators of records with fields. The key fields are compared one after the other,
/// each with its own comparator, until a field decides.
///
/// <para>PORT NOTE: corresponds to Java's <c>TupleComparatorBase</c>, whose code <c>PojoComparator</c>
/// repeats. Java also wraps the loops over the keys in try blocks and so reports an error inside the
/// comparator of a field as a null or missing key. Here, only reading a key reports these.</para>
/// </summary>
/// <typeparam name="T">The type of the records.</typeparam>
[Internal]
public abstract class KeyFieldsComparator<T> : CompositeTypeComparator<T>
{
    // the lengths of the leading keys that make up the normalized key
    private readonly int[] _normalizedKeyLengths;

    // whether the normalized key lacks a part of the keys, even at its full length
    private readonly bool _isNormalizedKeyIncomplete;

    /// <param name="keys">The key fields, in the order in which they are compared.</param>
    private protected KeyFieldsComparator(KeyField<T>[] keys)
    {
        Keys = keys;

        // set up auxiliary fields for normalized key support
        var normalizedKeyLengths = new List<int>(keys.Length);
        int numCompleteKeys = 0;
        foreach (KeyField<T> key in keys)
        {
            TypeComparator k = key.Comparator;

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
                throw new ArgumentException(string.Create(
                    CultureInfo.InvariantCulture,
                    $"Comparator {k.GetType()} specifies an invalid length for the normalized key: {len}"));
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
            // not decide its order, as for a BigDecimal. The normalized key of the record then sorts
            // wrongly, or is not reported as a prefix.
            if (k.IsNormalizedKeyPrefixOnly(len))
            {
                break;
            }
            numCompleteKeys++;
        }
        _normalizedKeyLengths = normalizedKeyLengths.ToArray();
        _isNormalizedKeyIncomplete = numCompleteKeys < keys.Length;
    }

    private protected KeyFieldsComparator(KeyFieldsComparator<T> toClone)
    {
        Keys = Array.ConvertAll(toClone.Keys, key => key.Duplicate());

        _normalizedKeyLengths = toClone._normalizedKeyLengths;
        _isNormalizedKeyIncomplete = toClone._isNormalizedKeyIncomplete;
        NormalizeKeyLen = toClone.NormalizeKeyLen;
        InvertNormalizedKey = toClone.InvertNormalizedKey;
    }

    /// <summary>The key fields, in the order in which they are compared.</summary>
    private protected KeyField<T>[] Keys { get; }

    // --------------------------------------------------------------------------------------------
    //  Comparator Methods
    // --------------------------------------------------------------------------------------------

    public sealed override void GetFlatComparator(List<TypeComparator> flatComparators)
    {
        foreach (KeyField<T> key in Keys)
        {
            flatComparators.AddRange(key.Comparator.GetFlatComparators());
        }
    }

    public sealed override int Hash(T record)
    {
        KeyField<T>[] keys = Keys;
        int code = keys[0].Hash(record);
        for (int i = 1; i < keys.Length; i++)
        {
            // salt code with (i % HashSalt.Length)-th salt component
            code = unchecked(code * KeyFieldsComparator.HashSalt[i & 0x1F]);
            code = unchecked(code + keys[i].Hash(record));
        }
        return code;
    }

    public sealed override void SetReference(T toCompare)
    {
        foreach (KeyField<T> key in Keys)
        {
            key.SetReference(toCompare);
        }
    }

    public sealed override bool EqualToReference(T candidate)
    {
        foreach (KeyField<T> key in Keys)
        {
            if (!key.EqualToReference(candidate))
            {
                return false;
            }
        }
        return true;
    }

    public sealed override int CompareToReference(TypeComparator<T> referencedComparator)
    {
        KeyField<T>[] keys = Keys;
        KeyField<T>[] otherKeys = ((KeyFieldsComparator<T>)referencedComparator).Keys;
        for (int i = 0; i < keys.Length; i++)
        {
            int cmp = keys[i].CompareToReference(otherKeys[i]);
            if (cmp != 0)
            {
                return cmp;
            }
        }
        return 0;
    }

    public sealed override int Compare(T first, T second)
    {
        foreach (KeyField<T> key in Keys)
        {
            int cmp = key.Compare(first, second);
            if (cmp != 0)
            {
                return cmp;
            }
        }
        return 0;
    }

    public sealed override bool SupportsNormalizedKey => _normalizedKeyLengths.Length > 0;

    public sealed override int NormalizeKeyLen { get; }

    public sealed override bool IsNormalizedKeyPrefixOnly(int keyBytes) =>
        _isNormalizedKeyIncomplete || NormalizeKeyLen == int.MaxValue || NormalizeKeyLen > keyBytes;

    public sealed override void PutNormalizedKey(T record, MemorySegment target, int offset, int numBytes)
    {
        for (int i = 0; i < _normalizedKeyLengths.Length && numBytes > 0; i++)
        {
            int len = Math.Min(numBytes, _normalizedKeyLengths[i]);
            Keys[i].PutNormalizedKey(record, target, offset, len);
            numBytes -= len;
            offset += len;
        }
    }

    public sealed override bool InvertNormalizedKey { get; }

    public sealed override bool SupportsSerializationWithKeyNormalization => false;

    public sealed override void WriteWithKeyNormalization(T record, IDataOutputView target) =>
        throw new NotSupportedException();

    public sealed override T ReadWithKeyDenormalization(T reuse, IDataInputView source) =>
        throw new NotSupportedException();

    public sealed override int ExtractKeys(object record, object?[] target, int index)
    {
        int localIndex = index;
        foreach (KeyField<T> key in Keys)
        {
            localIndex += key.ExtractKeys(record, target, localIndex);
        }
        return localIndex - index;
    }
}

/// <summary>The constants of <see cref="KeyFieldsComparator{T}"/>.</summary>
internal static class KeyFieldsComparator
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
