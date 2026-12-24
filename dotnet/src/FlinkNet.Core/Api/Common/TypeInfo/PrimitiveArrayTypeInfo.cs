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
using FlinkNet.Api.Common.Serialization;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Common.TypeUtils.Base.Arrays;

namespace FlinkNet.Api.Common.TypeInfo;

/// <summary>
/// A <see cref="TypeInformation{T}"/> for arrays of primitive types (int, long, double, ...).
/// Supports the creation of dedicated efficient serializers for these types.
/// </summary>
/// <typeparam name="T">The type represented by this type information, e.g., int[], double[],
/// long[]</typeparam>
[Public]
public class PrimitiveArrayTypeInfo<T> : TypeInformation<T>, IAtomicType<T>
{
    private readonly TypeSerializer<T> _serializer;

    private readonly Func<bool, TypeComparator<T>> _comparatorFactory;

    internal PrimitiveArrayTypeInfo(
        TypeSerializer<T> serializer, Func<bool, TypeComparator<T>> comparatorFactory)
    {
        _serializer = serializer;
        _comparatorFactory = comparatorFactory;
    }

    // --------------------------------------------------------------------------------------------

    [PublicEvolving]
    public override bool IsBasicType => false;

    [PublicEvolving]
    public override bool IsTupleType => false;

    [PublicEvolving]
    public override int Arity => 1;

    [PublicEvolving]
    public override int TotalFields => 1;

    [PublicEvolving]
    public override Type TypeClass => typeof(T);

    [PublicEvolving]
    public override bool IsKeyType => true;

    [PublicEvolving]
    public override TypeSerializer<T> CreateSerializer(ISerializerConfig config) => _serializer;

    /// <summary>Gets the class that represents the component type.</summary>
    [PublicEvolving]
    public Type ComponentClass => typeof(T).GetElementType()!;

    /// <summary>
    /// Gets the type information of the component type.
    ///
    /// <para>PORT NOTE: this is null for <c>byte[]</c>. Java's byte is an <c>sbyte</c> here, and there is no
    /// type information for <c>byte</c>.</para>
    /// </summary>
    [PublicEvolving]
    public TypeInformation? ComponentType => BasicTypeInfo.GetInfoFor(ComponentClass);

    /// <inheritdoc/>
    [PublicEvolving]
    public TypeComparator<T> CreateComparator(bool sortOrderAscending, ExecutionConfig executionConfig) =>
        _comparatorFactory(sortOrderAscending);

    // --------------------------------------------------------------------------------------------

    public override string ToString() => typeof(T).Name;

    public override bool Equals(object? obj) =>
        obj is PrimitiveArrayTypeInfo<T> other && other.CanEqual(this);

    public override int GetHashCode() => typeof(T).GetHashCode();

    public override bool CanEqual(object obj) => obj is PrimitiveArrayTypeInfo<T>;
}

/// <summary>The static registry of <see cref="PrimitiveArrayTypeInfo{T}"/> instances.</summary>
[Public]
public static class PrimitiveArrayTypeInfo
{
    public static readonly PrimitiveArrayTypeInfo<bool[]> BooleanPrimitiveArrayTypeInfo =
        Create(BasicTypeInfo.BooleanTypeInfo);

    /// <summary>The type information of binary data.</summary>
    public static readonly PrimitiveArrayTypeInfo<byte[]> BytePrimitiveArrayTypeInfo =
        Create(ascending => new UnsignedByteComparator(ascending));

    /// <summary>PORT NOTE: Java's <c>byte[]</c> can be binary data or numbers. The latter is an
    /// <c>sbyte[]</c> here.</summary>
    public static readonly PrimitiveArrayTypeInfo<sbyte[]> SBytePrimitiveArrayTypeInfo =
        Create(BasicTypeInfo.ByteTypeInfo);

    public static readonly PrimitiveArrayTypeInfo<short[]> ShortPrimitiveArrayTypeInfo =
        Create(BasicTypeInfo.ShortTypeInfo);

    public static readonly PrimitiveArrayTypeInfo<int[]> IntPrimitiveArrayTypeInfo =
        Create(BasicTypeInfo.IntTypeInfo);

    public static readonly PrimitiveArrayTypeInfo<long[]> LongPrimitiveArrayTypeInfo =
        Create(BasicTypeInfo.LongTypeInfo);

    public static readonly PrimitiveArrayTypeInfo<float[]> FloatPrimitiveArrayTypeInfo =
        Create(BasicTypeInfo.FloatTypeInfo);

    public static readonly PrimitiveArrayTypeInfo<double[]> DoublePrimitiveArrayTypeInfo =
        Create(BasicTypeInfo.DoubleTypeInfo);

    public static readonly PrimitiveArrayTypeInfo<char[]> CharPrimitiveArrayTypeInfo =
        Create(BasicTypeInfo.CharTypeInfo);

    private static readonly IReadOnlyDictionary<Type, TypeInformation> Types =
        new TypeInformation[]
        {
            BooleanPrimitiveArrayTypeInfo,
            BytePrimitiveArrayTypeInfo,
            SBytePrimitiveArrayTypeInfo,
            ShortPrimitiveArrayTypeInfo,
            IntPrimitiveArrayTypeInfo,
            LongPrimitiveArrayTypeInfo,
            FloatPrimitiveArrayTypeInfo,
            DoublePrimitiveArrayTypeInfo,
            CharPrimitiveArrayTypeInfo,
        }.ToDictionary(typeInfo => typeInfo.TypeClass);

    private static PrimitiveArrayTypeInfo<T[]> Create<T>(BasicTypeInfo<T> componentType)
        where T : struct =>
        Create(ascending => componentType.CreateComparator(ascending, null!));

    private static PrimitiveArrayTypeInfo<T[]> Create<T>(Func<bool, TypeComparator<T>> componentComparator)
        where T : struct =>
        new(
            PrimitiveArraySerializer<T>.Instance,
            ascending => new PrimitiveArrayComparator<T>(ascending, componentComparator(ascending)));

    /// <summary>
    /// Tries to get the type information for an array. Returns null, if the type is an array, but the
    /// component type is not a primitive type.
    /// </summary>
    /// <typeparam name="T">The class of the array.</typeparam>
    /// <exception cref="Functions.InvalidTypesException">Thrown, if the given class does not represent an
    /// array.</exception>
    [PublicEvolving]
    public static PrimitiveArrayTypeInfo<T>? GetInfoFor<T>() =>
        (PrimitiveArrayTypeInfo<T>?)GetInfoFor(typeof(T));

    /// <inheritdoc cref="GetInfoFor{T}"/>
    internal static TypeInformation? GetInfoFor(Type type) =>
        type.IsArray
            ? Types.GetValueOrDefault(type)
            : throw new Functions.InvalidTypesException("The given class is no array.");
}
