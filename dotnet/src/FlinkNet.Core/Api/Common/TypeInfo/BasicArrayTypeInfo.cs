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
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Api.Common.TypeUtils.Base.Arrays;
using FlinkNet.Api.TypeUtils.Runtime;

namespace FlinkNet.Api.Common.TypeInfo;

/// <summary>
/// Type information for arrays of basic types whose elements can be null, such as <c>string[]</c> and
/// <c>int?[]</c>.
/// </summary>
/// <typeparam name="T">The type (class) of the array itself.</typeparam>
/// <typeparam name="C">The type (class) of the array component, for example <c>int</c> for
/// <c>int?[]</c>.</typeparam>
[Public]
public sealed class BasicArrayTypeInfo<T, C> : TypeInformation<T>
{
    private readonly BasicTypeInfo<C> _componentInfo;

    private readonly TypeSerializer<T> _serializer;

    internal BasicArrayTypeInfo(BasicTypeInfo<C> componentInfo, TypeSerializer<T> serializer)
    {
        _componentInfo = componentInfo;
        _serializer = serializer;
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
    public Type ComponentTypeClass => _componentInfo.TypeClass;

    [PublicEvolving]
    public TypeInformation<C> ComponentInfo => _componentInfo;

    [PublicEvolving]
    public override bool IsKeyType => false;

    [PublicEvolving]
    public override TypeSerializer<T> CreateSerializer(ISerializerConfig config) => _serializer;

    // --------------------------------------------------------------------------------------------

    public override bool Equals(object? obj) => obj is BasicArrayTypeInfo<T, C> other && other.CanEqual(this);

    public override int GetHashCode() => typeof(T).GetHashCode();

    public override bool CanEqual(object obj) => obj is BasicArrayTypeInfo<T, C>;

    public override string ToString() => "BasicArrayTypeInfo<" + _componentInfo + ">";
}

/// <summary>The static registry of <see cref="BasicArrayTypeInfo{T, C}"/> instances.</summary>
[Public]
public static class BasicArrayTypeInfo
{
    public static readonly BasicArrayTypeInfo<string[], string> StringArrayTypeInfo =
        new(BasicTypeInfo.StringTypeInfo, StringArraySerializer.Instance!);

    public static readonly BasicArrayTypeInfo<bool?[], bool> BooleanArrayTypeInfo =
        Create(BasicTypeInfo.BooleanTypeInfo);

    public static readonly BasicArrayTypeInfo<sbyte?[], sbyte> ByteArrayTypeInfo =
        Create(BasicTypeInfo.ByteTypeInfo);

    public static readonly BasicArrayTypeInfo<short?[], short> ShortArrayTypeInfo =
        Create(BasicTypeInfo.ShortTypeInfo);

    public static readonly BasicArrayTypeInfo<int?[], int> IntArrayTypeInfo =
        Create(BasicTypeInfo.IntTypeInfo);

    public static readonly BasicArrayTypeInfo<long?[], long> LongArrayTypeInfo =
        Create(BasicTypeInfo.LongTypeInfo);

    public static readonly BasicArrayTypeInfo<float?[], float> FloatArrayTypeInfo =
        Create(BasicTypeInfo.FloatTypeInfo);

    public static readonly BasicArrayTypeInfo<double?[], double> DoubleArrayTypeInfo =
        Create(BasicTypeInfo.DoubleTypeInfo);

    public static readonly BasicArrayTypeInfo<char?[], char> CharArrayTypeInfo =
        Create(BasicTypeInfo.CharTypeInfo);

    private static readonly IReadOnlyDictionary<Type, TypeInformation> Types =
        new TypeInformation[]
        {
            StringArrayTypeInfo,
            BooleanArrayTypeInfo,
            ByteArrayTypeInfo,
            ShortArrayTypeInfo,
            IntArrayTypeInfo,
            LongArrayTypeInfo,
            FloatArrayTypeInfo,
            DoubleArrayTypeInfo,
            CharArrayTypeInfo,
        }.ToDictionary(typeInfo => typeInfo.TypeClass);

    private static BasicArrayTypeInfo<C?[], C> Create<C>(BasicTypeInfo<C> componentInfo)
        where C : struct =>
        new(
            componentInfo,
            new GenericArraySerializer<C?>(
                new ConvertingSerializer<C?, C>(componentInfo.CreateSerializer(null!))));

    /// <summary>
    /// Tries to get the type information for an array. Returns null, if the type is an array, but not one
    /// of a basic type.
    /// </summary>
    /// <typeparam name="T">The type (class) of the array itself.</typeparam>
    /// <typeparam name="C">The type (class) of the array component.</typeparam>
    /// <exception cref="Functions.InvalidTypesException">If the given class is not an array.</exception>
    [PublicEvolving]
    public static BasicArrayTypeInfo<T, C>? GetInfoFor<T, C>() =>
        (BasicArrayTypeInfo<T, C>?)GetInfoFor(typeof(T));

    /// <inheritdoc cref="GetInfoFor{T, C}"/>
    internal static TypeInformation? GetInfoFor(Type type) =>
        type.IsArray
            ? Types.GetValueOrDefault(type)
            : throw new Functions.InvalidTypesException("The given class is no array.");
}
