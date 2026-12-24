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

namespace FlinkNet.Api.Common.TypeInfo;

/// <summary>
/// Type information for <see cref="DateOnly"/>, <see cref="TimeOnly"/> and <see cref="DateTime"/>, which
/// stand in for Java's LocalDate, LocalTime and LocalDateTime.
/// </summary>
/// <typeparam name="T">The type of the date or time.</typeparam>
[PublicEvolving]
public class LocalTimeTypeInfo<T> : TypeInformation<T>, IAtomicType<T>
{
    private readonly TypeSerializer<T> _serializer;

    private readonly Func<bool, TypeComparator<T>> _comparatorFactory;

    internal LocalTimeTypeInfo(TypeSerializer<T> serializer, Func<bool, TypeComparator<T>> comparatorFactory)
    {
        _serializer = serializer;
        _comparatorFactory = comparatorFactory;
    }

    public override bool IsBasicType => false;

    public override bool IsTupleType => false;

    public override int Arity => 1;

    public override int TotalFields => 1;

    public override Type TypeClass => typeof(T);

    public override bool IsKeyType => true;

    public override TypeSerializer<T> CreateSerializer(ISerializerConfig config) => _serializer;

    public TypeComparator<T> CreateComparator(bool sortOrderAscending, ExecutionConfig executionConfig) =>
        _comparatorFactory(sortOrderAscending);

    // --------------------------------------------------------------------------------------------

    public override int GetHashCode() => HashCode.Combine(typeof(T), _serializer);

    public override bool CanEqual(object obj) => obj is LocalTimeTypeInfo<T>;

    public override bool Equals(object? obj) =>
        obj is LocalTimeTypeInfo<T> other && other.CanEqual(this) && _serializer.Equals(other._serializer);

    public override string ToString() => typeof(T).Name;
}

/// <summary>The static registry of <see cref="LocalTimeTypeInfo{T}"/> instances.</summary>
[PublicEvolving]
public static class LocalTimeTypeInfo
{
    public static readonly LocalTimeTypeInfo<DateOnly> LocalDate =
        new(LocalDateSerializer.Instance, ascending => new LocalDateComparator(ascending));

    public static readonly LocalTimeTypeInfo<TimeOnly> LocalTime =
        new(LocalTimeSerializer.Instance, ascending => new LocalTimeComparator(ascending));

    public static readonly LocalTimeTypeInfo<DateTime> LocalDateTime =
        new(LocalDateTimeSerializer.Instance, ascending => new LocalDateTimeComparator(ascending));

    /// <summary>Returns the type information for the given type, or null if it is another
    /// type.</summary>
    public static LocalTimeTypeInfo<T>? GetInfoFor<T>() => (LocalTimeTypeInfo<T>?)GetInfoFor(typeof(T));

    /// <inheritdoc cref="GetInfoFor{T}"/>
    internal static TypeInformation? GetInfoFor(Type type) =>
        type == typeof(DateOnly) ? LocalDate
            : type == typeof(TimeOnly) ? LocalTime
            : type == typeof(DateTime) ? LocalDateTime
            : null;
}
