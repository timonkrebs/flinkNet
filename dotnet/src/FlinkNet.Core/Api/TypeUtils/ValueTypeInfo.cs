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
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Api.TypeUtils.Runtime;
using FlinkNet.Types;

namespace FlinkNet.Api.TypeUtils;

/// <summary>
/// Type information for data types that implement the <see cref="IValue"/> interface. The value
/// interface allows types to define their custom serialization and deserialization routines.
///
/// <para>PORT NOTE: Java also takes the serializer and the comparator of a basic value such as
/// <see cref="IntValue"/> for its subclasses. That serializer creates objects of the basic value,
/// so using them as the subclass fails. Here, a subclass is a custom value like any other. If it
/// writes more than the basic value, it has to implement <see cref="IValue"/> again.</para>
/// </summary>
/// <typeparam name="T">The type of the class represented by this type information.</typeparam>
[Public]
public class ValueTypeInfo<T> : TypeInformation<T>, IAtomicType<T>
    where T : class, IValue, new()
{
    private static readonly bool IsCopyable = typeof(ICopyableValue<T>).IsAssignableFrom(typeof(T));

    [PublicEvolving]
    public ValueTypeInfo()
    {
    }

    [PublicEvolving]
    public override int Arity => 1;

    [PublicEvolving]
    public override int TotalFields => 1;

    [PublicEvolving]
    public override Type TypeClass => typeof(T);

    [PublicEvolving]
    public override bool IsBasicType => false;

    /// <summary>Whether the type is Flink's value for a basic type, such as
    /// <see cref="IntValue"/>.</summary>
    [PublicEvolving]
    public bool IsBasicValueType => ValueTypeInfo.BasicValues.ContainsKey(typeof(T));

    [PublicEvolving]
    public override bool IsTupleType => false;

    [PublicEvolving]
    public override bool IsKeyType => typeof(IComparable<T>).IsAssignableFrom(typeof(T));

    public override TypeSerializer<T> CreateSerializer(ISerializerConfig config)
    {
        if (ValueTypeInfo.BasicValues.TryGetValue(typeof(T), out var basicValue))
        {
            return (TypeSerializer<T>)basicValue.Serializer;
        }
        return IsCopyable
            ? (TypeSerializer<T>)CreateGeneric(typeof(CopyableValueSerializer<>))
            : new ValueSerializer<T>();
    }

    /// <inheritdoc/>
    /// <exception cref="InvalidOperationException">If the type is not a key type.</exception>
    [PublicEvolving]
    public TypeComparator<T> CreateComparator(bool sortOrderAscending, ExecutionConfig executionConfig)
    {
        if (!IsKeyType)
        {
            throw new InvalidOperationException(
                "The type " + typeof(T) + " is not comparable, it does not implement IComparable<"
                    + typeof(T).Name + ">.");
        }
        if (ValueTypeInfo.BasicValues.TryGetValue(typeof(T), out var basicValue))
        {
            return (TypeComparator<T>)basicValue.CreateComparator(sortOrderAscending);
        }
        return (TypeComparator<T>)CreateGeneric(
            IsCopyable ? typeof(CopyableValueComparator<>) : typeof(ValueComparator<>),
            sortOrderAscending);
    }

    // T does not have the constraints of these classes at compile time
    private static object CreateGeneric(Type definition, params object[] arguments) =>
        Activator.CreateInstance(definition.MakeGenericType(typeof(T)), arguments)!;

    // --------------------------------------------------------------------------------------------

    public override int GetHashCode() => typeof(T).GetHashCode();

    public override bool Equals(object? obj) => obj is ValueTypeInfo<T> other && other.CanEqual(this);

    public override bool CanEqual(object obj) => obj is ValueTypeInfo<T>;

    public override string ToString() => "ValueType<" + typeof(T).Name + ">";
}

/// <summary>The <see cref="ValueTypeInfo{T}"/> instances for Flink's values for basic
/// types.</summary>
[Public]
public static class ValueTypeInfo
{
    public static readonly ValueTypeInfo<BooleanValue> BooleanValueTypeInfo = new();

    public static readonly ValueTypeInfo<ByteValue> ByteValueTypeInfo = new();

    public static readonly ValueTypeInfo<CharValue> CharValueTypeInfo = new();

    public static readonly ValueTypeInfo<DoubleValue> DoubleValueTypeInfo = new();

    public static readonly ValueTypeInfo<FloatValue> FloatValueTypeInfo = new();

    public static readonly ValueTypeInfo<IntValue> IntValueTypeInfo = new();

    public static readonly ValueTypeInfo<LongValue> LongValueTypeInfo = new();

    public static readonly ValueTypeInfo<NullValue> NullValueTypeInfo = new();

    public static readonly ValueTypeInfo<ShortValue> ShortValueTypeInfo = new();

    public static readonly ValueTypeInfo<StringValue> StringValueTypeInfo = new();

    /// <summary>The serializers and comparators of the values for basic types.</summary>
    internal static readonly
        IReadOnlyDictionary<Type, (TypeSerializer Serializer, Func<bool, TypeComparator> CreateComparator)>
        BasicValues = new Dictionary<Type, (TypeSerializer, Func<bool, TypeComparator>)>
        {
            [typeof(BooleanValue)] =
                (BooleanValueSerializer.Instance, ascending => new BooleanValueComparator(ascending)),
            [typeof(ByteValue)] =
                (ByteValueSerializer.Instance, ascending => new ByteValueComparator(ascending)),
            [typeof(CharValue)] =
                (CharValueSerializer.Instance, ascending => new CharValueComparator(ascending)),
            [typeof(DoubleValue)] =
                (DoubleValueSerializer.Instance, ascending => new DoubleValueComparator(ascending)),
            [typeof(FloatValue)] =
                (FloatValueSerializer.Instance, ascending => new FloatValueComparator(ascending)),
            [typeof(IntValue)] =
                (IntValueSerializer.Instance, ascending => new IntValueComparator(ascending)),
            [typeof(LongValue)] =
                (LongValueSerializer.Instance, ascending => new LongValueComparator(ascending)),
            [typeof(NullValue)] =
                (NullValueSerializer.Instance, _ => NullValueComparator.GetInstance()),
            [typeof(ShortValue)] =
                (ShortValueSerializer.Instance, ascending => new ShortValueComparator(ascending)),
            [typeof(StringValue)] =
                (StringValueSerializer.Instance, ascending => new StringValueComparator(ascending)),
        };

    /// <summary>Returns the type information of the given value for a basic type, or null if the
    /// type is not one of these.</summary>
    internal static TypeInformation? GetInfoForBasicValue(Type type) =>
        BasicValues.ContainsKey(type) ? GetValueTypeInfo(type) : null;

    /// <summary>Creates the type information of an <see cref="IValue"/> type, which has to be a class
    /// with a public parameterless constructor.</summary>
    internal static TypeInformation GetValueTypeInfo(Type type) =>
        (TypeInformation)Activator.CreateInstance(typeof(ValueTypeInfo<>).MakeGenericType(type))!;
}
