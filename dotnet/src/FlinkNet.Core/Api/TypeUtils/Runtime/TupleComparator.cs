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

/// <summary>Comparator for Flink tuples.</summary>
/// <typeparam name="T">The tuple type.</typeparam>
[Internal]
public sealed class TupleComparator<T> : KeyFieldsComparator<T>
    where T : Tuple
{
    // the positions of the key fields
    private readonly int[] _keyPositions;

    // the first n fields, to deserialize them for comparison
    private readonly SerializedFieldPair[] _serializedFields;

    /// <param name="keyPositions">The positions of the key fields, in the order in which they are
    /// compared.</param>
    /// <param name="comparators">The comparators of the key fields, in the same order.</param>
    /// <param name="serializers">The serializers of the first fields of the tuple, at least up to
    /// the last key field.</param>
    public TupleComparator(int[] keyPositions, TypeComparator[] comparators, TypeSerializer[] serializers)
        : base(CreateKeys(keyPositions, comparators))
    {
        _keyPositions = [.. keyPositions];
        _serializedFields = serializers
            .Select((serializer, pos) => serializer.CreateFieldPair(pos))
            .ToArray();
    }

    private TupleComparator(TupleComparator<T> toClone)
        : base(toClone)
    {
        _keyPositions = toClone._keyPositions;
        _serializedFields = Array.ConvertAll(toClone._serializedFields, field => field.Duplicate());
    }

    private static KeyField<T>[] CreateKeys(int[] keyPositions, TypeComparator[] comparators)
    {
        if (keyPositions.Length != comparators.Length)
        {
            throw new ArgumentException(
                $"The number of key positions ({keyPositions.Length}) does not match the number of "
                    + $"comparators ({comparators.Length}).");
        }
        return comparators
            .Zip(keyPositions, (comparator, pos) => comparator.CreateTupleKey<T>(pos))
            .ToArray();
    }

    public override int CompareSerialized(IDataInputView firstSource, IDataInputView secondSource)
    {
        foreach (SerializedFieldPair field in _serializedFields)
        {
            field.Deserialize(firstSource, secondSource);
        }

        for (int i = 0; i < _keyPositions.Length; i++)
        {
            int position = _keyPositions[i];
            if ((uint)position >= (uint)_serializedFields.Length)
            {
                throw new KeyFieldOutOfBoundsException(position);
            }
            int cmp = _serializedFields[position].Compare(Keys[i].Comparator);
            if (cmp != 0)
            {
                return cmp;
            }
        }
        return 0;
    }

    public override TypeComparator<T> Duplicate() => new TupleComparator<T>(this);
}
