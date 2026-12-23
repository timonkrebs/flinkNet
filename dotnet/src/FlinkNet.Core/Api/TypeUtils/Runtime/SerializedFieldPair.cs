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

namespace FlinkNet.Api.TypeUtils.Runtime;

/// <summary>
/// A field of the two serialized records that a <see cref="TupleComparator{T}"/> compares: its position
/// in the tuples, its serializer and the two values that were read last.
///
/// <para>PORT NOTE: has no counterpart in Java, where the tuple comparator reads the values into arrays
/// of objects. In .NET, that would box every value type. This class knows the type of its values
/// instead.</para>
/// </summary>
internal abstract class SerializedFieldPair
{
    /// <summary>Creates a pair for the same field that does not share any state with this one.</summary>
    public abstract SerializedFieldPair Duplicate();

    /// <summary>Reads the field of both records.</summary>
    public abstract void Deserialize(IDataInputView firstSource, IDataInputView secondSource);

    /// <summary>Compares the two values.</summary>
    /// <exception cref="NullKeyFieldException">If one of them is null.</exception>
    public abstract int Compare(TypeComparator comparator);
}

/// <inheritdoc/>
/// <typeparam name="TValue">The type that the serializer works on.</typeparam>
internal sealed class SerializedFieldPair<TValue>(int position, TypeSerializer<TValue> serializer)
    : SerializedFieldPair
{
    private readonly TypeSerializer<TValue> _serializer = serializer;

    private bool _hasInstances;

    private TValue? _first;

    private TValue? _second;

    public override SerializedFieldPair Duplicate() =>
        new SerializedFieldPair<TValue>(position, _serializer.Duplicate());

    public override void Deserialize(IDataInputView firstSource, IDataInputView secondSource)
    {
        if (!_hasInstances)
        {
            _first = _serializer.CreateInstance();
            _second = _serializer.CreateInstance();
            _hasInstances = true;
        }
        _first = Deserialize(_first, firstSource);
        _second = Deserialize(_second, secondSource);
    }

    private TValue? Deserialize(TValue? reuse, IDataInputView source) =>
        reuse is null ? _serializer.Deserialize(source) : _serializer.Deserialize(reuse, source);

    public override int Compare(TypeComparator comparator)
    {
        if (_first is null || _second is null)
        {
            throw new NullKeyFieldException(position);
        }
        return comparator is TypeComparator<TValue> typedComparator
            ? typedComparator.Compare(_first, _second)
            : comparator.UntypedCompare(_first, _second);
    }
}
