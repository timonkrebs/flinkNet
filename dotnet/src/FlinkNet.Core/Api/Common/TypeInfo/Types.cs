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

using System.Numerics;
using System.Reflection;
using FlinkNet.Annotations;
using FlinkNet.Api.Common.Functions;
using FlinkNet.Api.TypeUtils;
using FlinkNet.Types;
using Tuple = FlinkNet.Api.Tuples.Tuple;

namespace FlinkNet.Api.Common.TypeInfo;

/// <summary>
/// This class gives access to the type information of the most common types for which Flink has built-in
/// serializers and comparators.
///
/// <para>In many cases, Flink tries to analyze generic signatures of functions to determine return types
/// automatically. This class is intended for cases where type information has to be supplied manually or
/// cases where automatic type inference results in an inefficient type.</para>
///
/// <para>A more convenient alternative might be <see cref="TypeInformation.Of{T}"/>.</para>
///
/// <para>PORT NOTE: Java's <c>VOID</c> and <c>SQL_*</c> are left out because .NET has no counterparts for
/// their types, and <c>GENERIC</c> because it uses Kryo. The types of <c>VARIANT</c> and <c>BITMAP</c> are
/// not ported yet. <see cref="Guid"/> and <see cref="TimeSpan"/> do not exist in Java.</para>
/// </summary>
/// <seealso cref="TypeInformation.Of{T}">to create type information from a type that will be
/// analyzed</seealso>
[PublicEvolving]
public static class Types
{
    /// <summary>Returns type information for <c>string</c>. Supports a null value.</summary>
    public static TypeInformation<string> String => BasicTypeInfo.StringTypeInfo;

    /// <summary>Returns type information for <c>sbyte</c>, which stands in for Java's <c>byte</c>. For
    /// binary data, see <see cref="PrimitiveArray{T}()"/>.</summary>
    public static TypeInformation<sbyte> Byte => BasicTypeInfo.ByteTypeInfo;

    /// <summary>Returns type information for <c>bool</c>.</summary>
    public static TypeInformation<bool> Boolean => BasicTypeInfo.BooleanTypeInfo;

    /// <summary>Returns type information for <c>short</c>.</summary>
    public static TypeInformation<short> Short => BasicTypeInfo.ShortTypeInfo;

    /// <summary>Returns type information for <c>int</c>.</summary>
    public static TypeInformation<int> Int => BasicTypeInfo.IntTypeInfo;

    /// <summary>Returns type information for <c>long</c>.</summary>
    public static TypeInformation<long> Long => BasicTypeInfo.LongTypeInfo;

    /// <summary>Returns type information for <c>float</c>.</summary>
    public static TypeInformation<float> Float => BasicTypeInfo.FloatTypeInfo;

    /// <summary>Returns type information for <c>double</c>.</summary>
    public static TypeInformation<double> Double => BasicTypeInfo.DoubleTypeInfo;

    /// <summary>Returns type information for <c>char</c>.</summary>
    public static TypeInformation<char> Char => BasicTypeInfo.CharTypeInfo;

    /// <summary>Returns type information for <c>decimal</c>, which stands in for Java's
    /// <c>BigDecimal</c>.</summary>
    public static TypeInformation<decimal> BigDec => BasicTypeInfo.BigDecTypeInfo;

    /// <summary>Returns type information for <see cref="BigInteger"/>.</summary>
    public static TypeInformation<BigInteger> BigInt => BasicTypeInfo.BigIntTypeInfo;

    /// <summary>Returns type information for <see cref="DateOnly"/>, which stands in for Java's
    /// <c>LocalDate</c>.</summary>
    public static TypeInformation<DateOnly> LocalDate => LocalTimeTypeInfo.LocalDate;

    /// <summary>Returns type information for <see cref="TimeOnly"/>, which stands in for Java's
    /// <c>LocalTime</c>.</summary>
    public static TypeInformation<TimeOnly> LocalTime => LocalTimeTypeInfo.LocalTime;

    /// <summary>Returns type information for <see cref="DateTime"/>, which stands in for Java's
    /// <c>LocalDateTime</c>.</summary>
    public static TypeInformation<DateTime> LocalDateTime => LocalTimeTypeInfo.LocalDateTime;

    /// <summary>Returns type information for <see cref="DateTimeOffset"/>, which stands in for Java's
    /// <c>Instant</c>.</summary>
    public static TypeInformation<DateTimeOffset> Instant => BasicTypeInfo.InstantTypeInfo;

    /// <summary>Returns type information for <see cref="System.Guid"/>.</summary>
    public static TypeInformation<Guid> Guid => BasicTypeInfo.GuidTypeInfo;

    /// <summary>Returns type information for <see cref="System.TimeSpan"/>.</summary>
    public static TypeInformation<TimeSpan> TimeSpan => BasicTypeInfo.TimeSpanTypeInfo;

    /// <summary>
    /// Returns type information for <see cref="FlinkNet.Types.Row"/> with fields of the given types. A row
    /// itself must not be null.
    ///
    /// <para>A row is a fixed-length, null-aware composite type for storing multiple values in a
    /// deterministic field order. Every field can be null regardless of the field's type. The type of row
    /// fields cannot be automatically inferred; therefore, it is required to provide type information
    /// whenever a row is produced.</para>
    ///
    /// <para>All row instances must strictly adhere to the schema defined by the type info.</para>
    ///
    /// <para>This method generates type information with fields of the given types; the fields have the
    /// default names (f0, f1, f2 ..).</para>
    /// </summary>
    /// <param name="types">The types of the row fields, e.g., Types.String, Types.Int</param>
    public static TypeInformation<Row> Row(params TypeInformation[] types) => new RowTypeInfo(types);

    /// <summary>
    /// Returns type information for <see cref="FlinkNet.Types.Row"/> with fields of the given types and
    /// with given names. A row must not be null.
    ///
    /// <para>A row is a fixed-length, null-aware composite type for storing multiple values in a
    /// deterministic field order. Every field can be null independent of the field's type. The type of row
    /// fields cannot be automatically inferred; therefore, it is required to provide type information
    /// whenever a row is used.</para>
    ///
    /// <para>All row instances must strictly adhere to the schema defined by the type info.</para>
    ///
    /// <para>Example use: <c>RowNamed(["name", "number"], Types.String, Types.Int)</c>.</para>
    /// </summary>
    /// <param name="fieldNames">array of field names</param>
    /// <param name="types">array of field types</param>
    public static TypeInformation<Row> RowNamed(string[] fieldNames, params TypeInformation[] types) =>
        new RowTypeInfo(types, fieldNames);

    /// <summary>
    /// Returns type information for subclasses of Flink's <see cref="FlinkNet.Api.Tuples.Tuple"/> (namely
    /// Tuple0 till Tuple25) with fields of the given types. A tuple must not be null.
    ///
    /// <para>A tuple is a fixed-length composite type for storing multiple values in a deterministic field
    /// order. Fields of a tuple are typed. Tuples are the most efficient composite type; a tuple does not
    /// support null-valued fields unless the type of the field supports nullability.</para>
    /// </summary>
    /// <typeparam name="T">The type of the tuple.</typeparam>
    /// <param name="types">The types of the tuple fields, e.g., Types.String, Types.Int</param>
    public static TypeInformation<T> Tuple<T>(params TypeInformation[] types)
        where T : Tuple, new() =>
        new TupleTypeInfo<T>(types);

    /// <summary>
    /// Returns type information for a subclass of Flink's <see cref="FlinkNet.Api.Tuples.Tuple"/> with the
    /// types of its fields. Such a class can extend Tuple0 till Tuple25 to add members for better
    /// readability. Additional members with data must not be added. A tuple must not be null.
    ///
    /// <code>
    /// public class MyTuple : Tuple2&lt;int, string&gt;
    /// {
    ///     public int GetId() => F0;
    /// }
    ///
    /// Types.Tuple&lt;MyTuple&gt;()
    /// </code>
    /// </summary>
    /// <typeparam name="T">The type of the tuple.</typeparam>
    /// <exception cref="InvalidTypesException">If the type of a field is not supported, or if the class is
    /// not a tuple because it adds data.</exception>
    public static TypeInformation<T> Tuple<T>()
        where T : Tuple, new()
    {
        TypeInformation<T> typeInfo = TypeExtractor.CreateTypeInfo<T>();
        return typeInfo is TupleTypeInfo<T>
            ? typeInfo
            : throw new InvalidTypesException("Tuple type expected but was: " + typeInfo);
    }

    /// <summary>
    /// Returns type information for a POJO: a public class or record whose data is public, see
    /// <see cref="PojoTypeInfo{T}"/>.
    ///
    /// <para>A POJO is a fixed-length and null-aware composite type. Every field can be null independent of
    /// the field's type.</para>
    /// </summary>
    /// <typeparam name="T">POJO class to be analyzed by Flink</typeparam>
    /// <exception cref="InvalidTypesException">If the class is not a POJO, or if the type of a field is not
    /// supported. Alternatively, you can use
    /// <see cref="Pojo{T}(IReadOnlyDictionary{string, TypeInformation})"/> to specify all fields
    /// manually.</exception>
    public static TypeInformation<T> Pojo<T>()
        where T : class
    {
        TypeInformation<T> typeInfo = TypeExtractor.CreateTypeInfo<T>();
        return typeInfo is PojoTypeInfo<T>
            ? typeInfo
            : throw new InvalidTypesException("POJO type expected but was: " + typeInfo);
    }

    /// <summary>
    /// Returns type information for a POJO (see <see cref="PojoTypeInfo{T}"/>) and allows to specify all
    /// fields manually.
    ///
    /// <para><b>Note:</b> In most cases the type information of fields can be determined automatically, we
    /// recommend to use <see cref="Pojo{T}()"/>.</para>
    /// </summary>
    /// <typeparam name="T">POJO class</typeparam>
    /// <param name="fields">map of fields that map a name to type information. The map key is the name of
    /// the field, or of the property that it belongs to, and the value is its type.</param>
    /// <exception cref="InvalidTypesException">If the class does not have one of the fields.</exception>
    public static TypeInformation<T> Pojo<T>(IReadOnlyDictionary<string, TypeInformation> fields)
        where T : class
    {
        var pojoFields = new List<PojoField>(fields.Count);
        foreach ((string name, TypeInformation type) in fields)
        {
            FieldInfo field = TypeExtractor.GetDeclaredField(typeof(T), name)
                ?? throw new InvalidTypesException($"Field '{name}' could not be accessed.");
            pojoFields.Add(new PojoField(field, type));
        }
        return new PojoTypeInfo<T>(pojoFields);
    }

    /// <summary>Returns type information for arrays of primitive type (such as <c>int[]</c>). The array
    /// must not be null.</summary>
    /// <param name="elementType">element type of the array (e.g. Types.Boolean, Types.Int,
    /// Types.Double)</param>
    /// <exception cref="ArgumentException">If the element type is not a primitive type.</exception>
    public static TypeInformation<T[]> PrimitiveArray<T>(TypeInformation<T> elementType)
    {
        ArgumentNullException.ThrowIfNull(elementType);
        return PrimitiveArray<T>();
    }

    /// <summary>
    /// Returns type information for arrays of primitive type (such as <c>int[]</c>). The array must not be
    /// null.
    ///
    /// <para>PORT NOTE: <c>PrimitiveArray&lt;byte&gt;()</c> is the counterpart of Java's
    /// <c>PRIMITIVE_ARRAY(BYTE)</c> for binary data. There is no type information for <c>byte</c>
    /// itself.</para>
    /// </summary>
    /// <typeparam name="T">element type of the array</typeparam>
    /// <exception cref="ArgumentException">If the element type is not a primitive type.</exception>
    public static TypeInformation<T[]> PrimitiveArray<T>() =>
        PrimitiveArrayTypeInfo.GetInfoFor<T[]>()
            ?? throw new ArgumentException("Invalid element type for a primitive array.");

    /// <summary>
    /// Returns type information for arrays of object types (such as <c>string[]</c>). The array itself must
    /// not be null. Null values for elements are supported.
    ///
    /// <para>PORT NOTE: elements of a value type cannot be null, unlike Java's <c>Integer</c>. For
    /// <c>int?[]</c>, use <see cref="TypeInformation.Of{T}"/>.</para>
    /// </summary>
    /// <param name="elementType">element type of the array</param>
    public static TypeInformation<T[]> ObjectArray<T>(TypeInformation<T> elementType) =>
        String.Equals(elementType)
            ? (TypeInformation<T[]>)(object)BasicArrayTypeInfo.StringArrayTypeInfo
            : ObjectArrayTypeInfo.GetInfoFor(elementType);

    /// <summary>
    /// Returns type information for Flink value types (classes that implement <see cref="IValue"/>).
    /// Built-in value types do not support null values (except for <see cref="StringValue"/>).
    ///
    /// <para>Value types describe their serialization and deserialization manually, instead of going through
    /// a general purpose serialization framework. A value type is reasonable when general purpose
    /// serialization would be highly inefficient. The wrapped value can be altered, allowing programmers to
    /// reuse objects and take pressure off the garbage collector.</para>
    ///
    /// <para>Flink provides built-in value types for all primitive types (such as
    /// <see cref="BooleanValue"/>, <see cref="IntValue"/>) as well as <see cref="StringValue"/> and
    /// <see cref="NullValue"/>.</para>
    /// </summary>
    /// <typeparam name="T">class that implements <see cref="IValue"/></typeparam>
    public static TypeInformation<T> Value<T>()
        where T : class, IValue, new() =>
        new ValueTypeInfo<T>();

    /// <summary>
    /// Returns type information for an <see cref="IDictionary{TKey, TValue}"/>. A map must not be null.
    /// Null values in keys are not supported. An entry's value can be null.
    ///
    /// <para><b>Note:</b> Flink does not preserve the concrete type. It converts a map into a
    /// <see cref="Dictionary{TKey, TValue}"/> when copying or deserializing.</para>
    /// </summary>
    /// <param name="keyType">type information for the map's keys</param>
    /// <param name="valueType">type information for the map's values</param>
    public static TypeInformation<IDictionary<TKey, TValue>> Map<TKey, TValue>(
        TypeInformation<TKey> keyType, TypeInformation<TValue> valueType)
        where TKey : notnull =>
        new MapTypeInfo<TKey, TValue>(keyType, valueType);

    /// <summary>
    /// Returns type information for an <see cref="IList{T}"/>. A list must not be null. Null values in
    /// elements are not supported.
    ///
    /// <para><b>Note:</b> Flink does not preserve the concrete type. It converts a list into a
    /// <see cref="List{T}"/> when copying or deserializing.</para>
    /// </summary>
    /// <param name="elementType">type information for the list's elements</param>
    public static TypeInformation<IList<T>> List<T>(TypeInformation<T> elementType) =>
        new ListTypeInfo<T>(elementType);

    /// <summary>
    /// Returns type information for an <see cref="ISet{T}"/>. A set must not be null. Null values in
    /// elements are not supported.
    ///
    /// <para><b>Note:</b> Flink does not preserve the concrete type. It converts a set into a
    /// <see cref="HashSet{T}"/> when copying or deserializing.</para>
    /// </summary>
    /// <param name="elementType">type information for the set's elements</param>
    public static TypeInformation<ISet<T>> Set<T>(TypeInformation<T> elementType) =>
        new SetTypeInfo<T>(elementType);

    /// <summary>Returns type information for enumerations. Null values are not supported.</summary>
    /// <typeparam name="T">enumeration type</typeparam>
    public static TypeInformation<T> Enum<T>()
        where T : struct, Enum =>
        new EnumTypeInfo<T>();

    /// <summary>
    /// Returns type information for Flink's <see cref="Either{TLeft, TRight}"/> type. Null values are not
    /// supported.
    ///
    /// <para>Either type can be used for a value of two possible types.</para>
    ///
    /// <para>Example use: <c>Types.Either(Types.String, Types.Int)</c></para>
    /// </summary>
    /// <param name="leftType">type information of left side /
    /// <see cref="Either{TLeft, TRight}.Left"/></param>
    /// <param name="rightType">type information of right side /
    /// <see cref="Either{TLeft, TRight}.Right"/></param>
    public static TypeInformation<Either<TLeft, TRight>> Either<TLeft, TRight>(
        TypeInformation<TLeft> leftType, TypeInformation<TRight> rightType) =>
        new EitherTypeInfo<TLeft, TRight>(leftType, rightType);
}
