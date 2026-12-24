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

namespace FlinkNet.Api.Common.TypeUtils.Base.Arrays;

/// <summary>
/// Compares arrays of a primitive type by their first elements that differ. If there are none, the
/// shorter array comes first.
///
/// <para>PORT NOTE: Java has a class for each primitive type. The one for <c>int[]</c> subtracts the
/// elements, which gives a wrong order if the difference is too large for an <c>int</c>.</para>
/// </summary>
/// <typeparam name="T">The type of the elements.</typeparam>
[Internal]
public sealed class PrimitiveArrayComparator<T> : TypeComparator<T[]>
    where T : struct
{
    private readonly bool _ascending;

    private readonly TypeComparator<T> _comparator;

    // For use by GetFlatComparators
    private readonly TypeComparator[] _comparators;

    private T[]? _reference;

    /// <param name="ascending">Whether this comparator orders ascending.</param>
    /// <param name="comparator">The comparator for the elements, with the same order.</param>
    public PrimitiveArrayComparator(bool ascending, TypeComparator<T> comparator)
    {
        _ascending = ascending;
        _comparator = comparator;
        _comparators = [this];
    }

    public override int Hash(T[] record)
    {
        int result = 0;
        foreach (T element in record)
        {
            result += _comparator.Hash(element);
        }
        return result;
    }

    public override void SetReference(T[] toCompare) => _reference = toCompare;

    public override bool EqualToReference(T[] candidate) => Compare(_reference!, candidate) == 0;

    public override int CompareToReference(TypeComparator<T[]> referencedComparator) =>
        Compare(((PrimitiveArrayComparator<T>)referencedComparator)._reference!, _reference!);

    public override int Compare(T[] first, T[] second)
    {
        int count = Math.Min(first.Length, second.Length);
        for (int i = 0; i < count; i++)
        {
            int cmp = _comparator.Compare(first[i], second[i]);
            if (cmp != 0)
            {
                return cmp;
            }
        }
        return CompareLengths(first.Length, second.Length);
    }

    public override int CompareSerialized(IDataInputView firstSource, IDataInputView secondSource)
    {
        int firstCount = firstSource.ReadInt();
        int secondCount = secondSource.ReadInt();
        for (int i = 0; i < Math.Min(firstCount, secondCount); i++)
        {
            int cmp = _comparator.CompareSerialized(firstSource, secondSource);
            if (cmp != 0)
            {
                return cmp;
            }
        }
        return CompareLengths(firstCount, secondCount);
    }

    private int CompareLengths(int first, int second) =>
        _ascending ? first.CompareTo(second) : second.CompareTo(first);

    public override int ExtractKeys(object record, object?[] target, int index)
    {
        target[index] = record;
        return 1;
    }

    public override TypeComparator[] GetFlatComparators() => _comparators;

    public override bool SupportsNormalizedKey => false;

    public override bool SupportsSerializationWithKeyNormalization => false;

    public override int NormalizeKeyLen => 0;

    public override bool IsNormalizedKeyPrefixOnly(int keyBytes) => throw new NotSupportedException();

    public override void PutNormalizedKey(T[] record, MemorySegment target, int offset, int numBytes) =>
        throw new NotSupportedException();

    public override void WriteWithKeyNormalization(T[] record, IDataOutputView target) =>
        throw new NotSupportedException();

    public override T[] ReadWithKeyDenormalization(T[] reuse, IDataInputView source) =>
        throw new NotSupportedException();

    public override bool InvertNormalizedKey => !_ascending;

    public override PrimitiveArrayComparator<T> Duplicate() =>
        new(_ascending, _comparator.Duplicate()) { _reference = _reference };
}
