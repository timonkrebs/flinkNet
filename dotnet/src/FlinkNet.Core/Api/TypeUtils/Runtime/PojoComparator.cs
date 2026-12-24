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

using System.Reflection;
using FlinkNet.Annotations;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Core.Memory;

namespace FlinkNet.Api.TypeUtils.Runtime;

/// <summary>
/// Comparator for POJOs, see <see cref="PojoTypeInfo{T}"/>.
///
/// <para>PORT NOTE: Java passes a key that is null on to the comparator of the field, which mostly fails
/// with a NullPointerException. The port reports the name of the field instead. <c>getKeyFields</c> and
/// <c>accessField</c>, which nothing else in Flink uses, are left out.</para>
/// </summary>
/// <typeparam name="T">The type of the POJO.</typeparam>
[Internal]
public sealed class PojoComparator<T> : KeyFieldsComparator<T>
    where T : class
{
    private readonly TypeSerializer<T> _serializer;

    // the serialized records that were compared last
    private T? _first;

    private T? _second;

    /// <param name="keyFields">The key fields, in the order in which they are compared.</param>
    /// <param name="comparators">The comparators of the key fields, in the same order.</param>
    /// <param name="serializer">The serializer of the POJO.</param>
    public PojoComparator(
        FieldInfo[] keyFields, TypeComparator[] comparators, TypeSerializer<T> serializer)
        : base(CreateKeys(keyFields, comparators))
    {
        _serializer = serializer;
    }

    private PojoComparator(PojoComparator<T> toClone)
        : base(toClone)
    {
        _serializer = toClone._serializer.Duplicate();
    }

    private static KeyField<T>[] CreateKeys(FieldInfo[] keyFields, TypeComparator[] comparators)
    {
        if (keyFields.Length != comparators.Length)
        {
            throw new ArgumentException(
                $"The number of key fields ({keyFields.Length}) does not match the number of comparators"
                    + $" ({comparators.Length}).");
        }
        return comparators
            .Zip(keyFields, (comparator, field) => comparator.CreatePojoKey<T>(field))
            .ToArray();
    }

    public override int CompareSerialized(IDataInputView firstSource, IDataInputView secondSource)
    {
        // sorting compares many records, so unlike in Java, the objects are reused
        _first = Deserialize(_first, firstSource);
        _second = Deserialize(_second, secondSource);
        return Compare(_first, _second);
    }

    private T Deserialize(T? reuse, IDataInputView source) =>
        reuse is null ? _serializer.Deserialize(source) : _serializer.Deserialize(reuse, source);

    public override TypeComparator<T> Duplicate() => new PojoComparator<T>(this);
}
