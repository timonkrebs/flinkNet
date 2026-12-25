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

namespace FlinkNet.Api.TypeUtils.Runtime;

/// <summary>
/// Null-aware comparator that wraps a comparator which does not support null references.
///
/// <para>NOTE: This class assumes to be used within a composite type comparator (such as
/// <see cref="RowComparator"/>) that handles serialized comparison.</para>
///
/// <para>PORT NOTE: it compares objects, as the fields of a row are. A comparator of <c>int</c>, for
/// example, could not be asked to compare null.</para>
/// </summary>
/// <typeparam name="T">The type that the wrapped comparator works on.</typeparam>
[Internal]
public sealed class NullAwareComparator<T> : TypeComparator<object?>
{
    private readonly TypeComparator<T> _wrappedComparator;

    private readonly bool _order;

    // number of flat fields
    private readonly int _flatFields;

    // stores the null for reference comparison
    private bool _nullReference;

    /// <param name="wrappedComparator">The comparator of the values that are not null.</param>
    /// <param name="order">Whether the order is ascending. A null is smaller than every other value, so it
    /// comes last if the order is descending.</param>
    public NullAwareComparator(TypeComparator<T> wrappedComparator, bool order)
    {
        ArgumentNullException.ThrowIfNull(wrappedComparator);
        _wrappedComparator = wrappedComparator;
        _order = order;
        _flatFields = wrappedComparator.GetFlatComparators().Length;
    }

    public override int Hash(object? record) => record is null ? 0 : _wrappedComparator.Hash((T)record);

    public override void SetReference(object? toCompare)
    {
        _nullReference = toCompare is null;
        if (toCompare is not null)
        {
            _wrappedComparator.SetReference((T)toCompare);
        }
    }

    public override bool EqualToReference(object? candidate) =>
        candidate is null || _nullReference
            ? candidate is null && _nullReference
            : _wrappedComparator.EqualToReference((T)candidate);

    public override int CompareToReference(TypeComparator<object?> referencedComparator)
    {
        var otherComparator = (NullAwareComparator<T>)referencedComparator;
        return _nullReference || otherComparator._nullReference
            ? CompareNulls(otherComparator._nullReference, _nullReference)
            : _wrappedComparator.CompareToReference(otherComparator._wrappedComparator);
    }

    public override int Compare(object? first, object? second) =>
        first is null || second is null
            ? CompareNulls(first is null, second is null)
            : _wrappedComparator.Compare((T)first, (T)second);

    /// <summary>Compares two values of which at least one is null.</summary>
    private int CompareNulls(bool firstIsNull, bool secondIsNull) =>
        firstIsNull == secondIsNull ? 0 : firstIsNull == _order ? -1 : 1;

    public override int CompareSerialized(IDataInputView firstSource, IDataInputView secondSource) =>
        throw new NotSupportedException("Comparator does not support null-aware serialized comparison.");

    public override bool SupportsNormalizedKey => _wrappedComparator.SupportsNormalizedKey;

    public override bool SupportsSerializationWithKeyNormalization => false;

    public override int NormalizeKeyLen
    {
        get
        {
            // add one for a null byte
            int len = _wrappedComparator.NormalizeKeyLen;
            return len == int.MaxValue ? int.MaxValue : len + 1;
        }
    }

    public override bool IsNormalizedKeyPrefixOnly(int keyBytes) =>
        _wrappedComparator.IsNormalizedKeyPrefixOnly(keyBytes - 1);

    public override void PutNormalizedKey(object? record, MemorySegment target, int offset, int numBytes)
    {
        if (numBytes <= 0)
        {
            return;
        }

        target.PutBoolean(offset, record is not null);
        if (record is not null)
        {
            _wrappedComparator.PutNormalizedKey((T)record, target, offset + 1, numBytes - 1);
            return;
        }

        // write padding
        for (int i = 1; i < numBytes; i++)
        {
            target.Put(offset + i, 0);
        }
    }

    public override void WriteWithKeyNormalization(object? record, IDataOutputView target) =>
        throw new NotSupportedException("Record serialization with leading normalized keys not supported.");

    public override object? ReadWithKeyDenormalization(object? reuse, IDataInputView source) =>
        throw new NotSupportedException(
            "Record deserialization with leading normalized keys not supported.");

    public override bool InvertNormalizedKey => _wrappedComparator.InvertNormalizedKey;

    public override TypeComparator<object?> Duplicate() =>
        new NullAwareComparator<T>(_wrappedComparator.Duplicate(), _order);

    /// <inheritdoc/>
    /// <remarks>If the record is null, so are all its keys.</remarks>
    public override int ExtractKeys(object? record, object?[] target, int index)
    {
        if (record is not null)
        {
            return _wrappedComparator.ExtractKeys(record, target, index);
        }
        Array.Clear(target, index, _flatFields);
        return _flatFields;
    }

    /// <summary>Returns the flat comparators of the wrapped comparator, all of them null-aware.</summary>
    public override TypeComparator[] GetFlatComparators() =>
        Array.ConvertAll<TypeComparator, TypeComparator>(
            _wrappedComparator.GetFlatComparators(), comparator => comparator.AcceptNull(_order));

    internal override TypeComparator<object?> AcceptNull(bool order) => this;
}
