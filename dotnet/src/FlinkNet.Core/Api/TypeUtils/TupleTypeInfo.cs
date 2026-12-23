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
using FlinkNet.Api.Common;
using FlinkNet.Api.Common.Serialization;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Tuples;
using FlinkNet.Api.TypeUtils.Runtime;
using Tuple = FlinkNet.Api.Tuples.Tuple;

namespace FlinkNet.Api.TypeUtils;

/// <summary>
/// A <see cref="TypeInformation{T}"/> for the tuple types. The names of the fields are <c>f0</c>,
/// <c>f1</c>, ... as in Java, although the members of the tuple classes are called <c>F0</c>,
/// <c>F1</c>, ...
///
/// <para>PORT NOTE: Java prints <c>Java Tuple2&lt;...&gt;</c>, to tell its tuples from Scala's. The
/// port prints <c>Tuple2&lt;...&gt;</c>.</para>
/// </summary>
/// <typeparam name="T">The type of the tuple.</typeparam>
[Public]
public sealed class TupleTypeInfo<T> : TupleTypeInfoBase<T>
    where T : Tuple, new()
{
    /// <summary>
    /// Creates the type information of a tuple.
    ///
    /// <para>PORT NOTE: in Java, the number of field types determines the tuple class. In .NET,
    /// the field types are a part of the class, <c>Tuple2&lt;int, string&gt;</c>, so the type
    /// information of the fields has to match it.</para>
    /// </summary>
    /// <param name="types">The type information of the fields.</param>
    /// <exception cref="ArgumentException">If the type information does not match the fields of
    /// the tuple.</exception>
    [PublicEvolving]
    public TupleTypeInfo(params TypeInformation[] types)
        : base(types)
    {
        Type[] fieldTypes = TupleTypeInfo.GetFieldTypes<T>();
        if (types.Length != fieldTypes.Length)
        {
            throw new ArgumentException(
                $"Tuple arity ({fieldTypes.Length}) does not match the number of field types "
                    + $"({types.Length}).");
        }
        for (int i = 0; i < types.Length; i++)
        {
            if (!fieldTypes[i].IsAssignableFrom(types[i].TypeClass))
            {
                throw new ArgumentException(
                    $"The field at position {i} is of type {fieldTypes[i]}, but its type information "
                        + $"is for {types[i].TypeClass}.");
            }
        }
    }

    [PublicEvolving]
    public override string[] GetFieldNames() =>
        Enumerable.Range(0, Arity).Select(pos => "f" + pos).ToArray();

    [PublicEvolving]
    public override int GetFieldIndex(string fieldName) => Array.IndexOf(GetFieldNames(), fieldName);

    [PublicEvolving]
    public override TupleSerializer<T> CreateSerializer(ISerializerConfig config) =>
        typeof(T) == typeof(Tuple0)
            ? (TupleSerializer<T>)(object)Tuple0Serializer.Instance
            : TupleSerializer<T>.ForFields(
                FieldTypes.Select(type => type.CreateSerializer(config)).ToArray());

    protected override ITypeComparatorBuilder CreateTypeComparatorBuilder() =>
        new TupleTypeComparatorBuilder(this);

    private sealed class TupleTypeComparatorBuilder(TupleTypeInfo<T> typeInfo) : ITypeComparatorBuilder
    {
        private readonly List<TypeComparator> _fieldComparators = [];

        private readonly List<int> _logicalKeyFields = [];

        public void InitializeTypeComparatorBuilder(int size)
        {
            _fieldComparators.EnsureCapacity(size);
            _logicalKeyFields.EnsureCapacity(size);
        }

        public void AddComparatorField(int fieldId, TypeComparator comparator)
        {
            _fieldComparators.Add(comparator);
            _logicalKeyFields.Add(fieldId);
        }

        public TypeComparator<T> CreateTypeComparator(ExecutionConfig config)
        {
            if (_fieldComparators.Count == 0)
            {
                throw new InvalidOperationException(
                    "No field comparators were defined for the TupleTypeComparatorBuilder.");
            }

            // to compare serialized tuples, all fields up to the last key have to be read
            TypeSerializer[] fieldSerializers = typeInfo.FieldTypes
                .Take(_logicalKeyFields.Max() + 1)
                .Select(type => type.CreateSerializer(config.SerializerConfig))
                .ToArray();

            return new TupleComparator<T>(
                _logicalKeyFields.ToArray(), _fieldComparators.ToArray(), fieldSerializers);
        }
    }

    public override IReadOnlyDictionary<string, TypeInformation?> GetGenericParameters() =>
        Enumerable.Range(0, Arity).ToDictionary(pos => "T" + pos, pos => (TypeInformation?)GetTypeAt(pos));

    // --------------------------------------------------------------------------------------------

    public override bool Equals(object? obj) => obj is TupleTypeInfo<T> && base.Equals(obj);

    public override int GetHashCode() => base.GetHashCode();

    public override bool CanEqual(object obj) => obj is TupleTypeInfo<T>;
}

/// <summary>Creates the <see cref="TupleTypeInfo{T}"/> of tuples whose field types determine their
/// type information.</summary>
[Public]
public static class TupleTypeInfo
{
    /// <summary>
    /// Creates the type information of a tuple whose fields all have basic types, see
    /// <see cref="BasicTypeInfo"/>.
    ///
    /// <para>PORT NOTE: Java takes the field types as arguments. Here, they are those of the
    /// tuple class.</para>
    /// </summary>
    /// <typeparam name="T">The type of the tuple.</typeparam>
    /// <exception cref="ArgumentException">If a field does not have a basic type.</exception>
    [PublicEvolving]
    public static TupleTypeInfo<T> GetBasicTupleTypeInfo<T>()
        where T : Tuple, new() =>
        Create<T>(BasicTypeInfo.GetInfoFor, "basic type");

    /// <summary>
    /// Creates the type information of a tuple whose fields all have basic types or are the
    /// values for basic types, such as <see cref="FlinkNet.Types.IntValue"/>.
    ///
    /// <para>PORT NOTE: Java takes the field types as arguments. Here, they are those of the
    /// tuple class.</para>
    /// </summary>
    /// <typeparam name="T">The type of the tuple.</typeparam>
    /// <exception cref="ArgumentException">If a field has another type.</exception>
    [PublicEvolving]
    public static TupleTypeInfo<T> GetBasicAndBasicValueTupleTypeInfo<T>()
        where T : Tuple, new() =>
        Create<T>(
            type => BasicTypeInfo.GetInfoFor(type) ?? ValueTypeInfo.GetInfoForBasicValue(type),
            "basic or value type");

    private static TupleTypeInfo<T> Create<T>(Func<Type, TypeInformation?> getInfoFor, string description)
        where T : Tuple, new() =>
        new(GetFieldTypes<T>()
            .Select((type, pos) =>
                getInfoFor(Nullable.GetUnderlyingType(type) ?? type)
                    ?? throw new ArgumentException($"Type at position {pos} is not a {description}."))
            .ToArray());

    /// <summary>Returns the types of the members F0, F1, ... of a tuple class.</summary>
    internal static Type[] GetFieldTypes<T>()
        where T : Tuple, new() =>
        Enumerable.Range(0, new T().Arity)
            .Select(pos => typeof(T).GetField("F" + pos)?.FieldType
                ?? throw new ArgumentException($"{typeof(T)} has no field F{pos}."))
            .ToArray();
}
