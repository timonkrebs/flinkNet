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

namespace FlinkNet.Api.TypeUtils.Runtime;

/// <summary>Comparator for <see cref="Row"/>. The key fields can be null. The kind of a row is
/// ignored.</summary>
[Internal]
public sealed class RowComparator : KeyFieldsComparator<Row>
{
    private readonly int _arity;

    // the first n fields, to deserialize them for comparison
    private readonly RowFieldSerializer[] _serializers;

    // cache for the deserialized fields
    private readonly Row _first;

    private readonly Row _second;

    /// <summary>General constructor for RowComparator.</summary>
    /// <param name="arity">the number of fields of the Row</param>
    /// <param name="keyPositions">key positions describe which fields are keys in what order</param>
    /// <param name="comparators">non-null-aware comparators for the key fields, in the same order as the
    /// key fields</param>
    /// <param name="serializers">serializers to deserialize the first n fields for comparison</param>
    /// <param name="orders">sorting orders for the fields</param>
    public RowComparator(
        int arity,
        int[] keyPositions,
        TypeComparator[] comparators,
        TypeSerializer[] serializers,
        bool[] orders)
        : base(CreateKeys(keyPositions, comparators, orders))
    {
        _arity = arity;
        _serializers = serializers.Select((serializer, pos) => serializer.CreateRowField(pos)).ToArray();
        _first = new Row(serializers.Length);
        _second = new Row(serializers.Length);
    }

    private RowComparator(RowComparator toClone)
        : base(toClone)
    {
        _arity = toClone._arity;
        _serializers = Array.ConvertAll(toClone._serializers, serializer => serializer.Duplicate());
        _first = new Row(_serializers.Length);
        _second = new Row(_serializers.Length);
    }

    private static KeyField<Row>[] CreateKeys(
        int[] keyPositions, TypeComparator[] comparators, bool[] orders)
    {
        if (keyPositions.Length != comparators.Length || orders.Length != comparators.Length)
        {
            throw new ArgumentException(
                $"The number of key positions ({keyPositions.Length}) and orders ({orders.Length}) does not "
                    + $"match the number of comparators ({comparators.Length}).");
        }
        return comparators
            .Select((comparator, i) => new RowKey(keyPositions[i], comparator.AcceptNull(orders[i])))
            .ToArray<KeyField<Row>>();
    }

    public override int CompareSerialized(IDataInputView firstSource, IDataInputView secondSource)
    {
        DeserializeFields(firstSource, _first);
        DeserializeFields(secondSource, _second);
        return Compare(_first, _second);
    }

    private void DeserializeFields(IDataInputView source, Row row)
    {
        // read bitmask
        int maskLength = RowSerializer.RowKindOffset + _arity;
        Span<bool> mask =
            maskLength <= MaskUtils.MaxLengthOnStack ? stackalloc bool[maskLength] : new bool[maskLength];
        MaskUtils.ReadIntoMask(source, mask);

        // deserialize fields
        Span<bool> nullMask = mask[RowSerializer.RowKindOffset..];
        for (int i = 0; i < _serializers.Length; i++)
        {
            row.SetField(i, nullMask[i] ? null : _serializers[i].Deserialize(row.GetField(i), source));
        }
    }

    public override TypeComparator<Row> Duplicate() => new RowComparator(this);
}
