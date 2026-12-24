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

using System.Linq.Expressions;
using FlinkNet.Util;

namespace FlinkNet.Api.TypeUtils.Runtime;

/// <summary>
/// Converts values between a type and the type that they are serialized as. <c>int?</c> is serialized as
/// <c>int</c>. Collections are serialized as the interface that stands in for Java's <c>List</c>,
/// <c>Map</c> or <c>Set</c>: <c>List&lt;T&gt;</c>, for example, as <c>IList&lt;T&gt;</c>.
///
/// <para>A collection that does not implement the other type is copied into a new one, for example a set
/// in a field of type <c>IEnumerable&lt;T&gt;</c> into a list.</para>
///
/// <para>PORT NOTE: has no counterpart in Java, where <c>Integer</c> and <c>int</c> have the same
/// serializer. In .NET, a serializer is for exactly one type. Of the collections, Java only supports
/// interfaces, and uses Kryo for a class such as <c>ArrayList</c>. If a field of type <c>Collection</c>
/// holds a set, Java fails.</para>
/// </summary>
internal static class TypeConversion
{
    /// <summary>The generic types that are serialized as another one, with the method that creates a
    /// collection for both of them.</summary>
    private static readonly Dictionary<Type, (Type SerializedType, string Copy)> Collections = new()
    {
        [typeof(List<>)] = (typeof(IList<>), nameof(ToList)),
        [typeof(IReadOnlyList<>)] = (typeof(IList<>), nameof(ToList)),
        [typeof(ICollection<>)] = (typeof(IList<>), nameof(ToList)),
        [typeof(IReadOnlyCollection<>)] = (typeof(IList<>), nameof(ToList)),
        [typeof(IEnumerable<>)] = (typeof(IList<>), nameof(ToList)),
        [typeof(Dictionary<,>)] = (typeof(IDictionary<,>), nameof(ToDictionary)),
        [typeof(IReadOnlyDictionary<,>)] = (typeof(IDictionary<,>), nameof(ToDictionary)),
        [typeof(HashSet<>)] = (typeof(ISet<>), nameof(ToHashSet)),
        [typeof(IReadOnlySet<>)] = (typeof(ISet<>), nameof(ToHashSet)),
    };

    /// <summary>Returns the type that the values of a type are serialized as. For most types, this is the
    /// type itself.</summary>
    public static Type GetSerializedType(Type type)
    {
        if (Nullable.GetUnderlyingType(type) is { } underlyingType)
        {
            return underlyingType;
        }
        return type.IsGenericType
            && Collections.TryGetValue(type.GetGenericTypeDefinition(), out (Type Definition, string) entry)
                ? entry.Definition.MakeGenericType(type.GetGenericArguments())
                : type;
    }

    /// <summary>Whether values of a type can be stored in a field.</summary>
    /// <param name="fieldType">The type of the field.</param>
    /// <param name="type">The type of the values. It can be the type that the field is serialized
    /// as.</param>
    public static bool IsAssignable(Type fieldType, Type type) =>
        fieldType.IsAssignableFrom(type) || GetSerializedType(fieldType) == type;

    /// <summary>Creates a function that converts between a type and the type that it is serialized
    /// as.</summary>
    public static Func<TFrom, TTo> Compile<TFrom, TTo>()
    {
        ParameterExpression value = Expression.Parameter(typeof(TFrom));
        return Expression.Lambda<Func<TFrom, TTo>>(Convert(value, typeof(TTo)), value).Compile();
    }

    /// <summary>Converts a value between a type and the type that it is serialized as.</summary>
    public static Expression Convert(Expression value, Type type)
    {
        if (type.IsAssignableFrom(value.Type)
            || (FindCopyMethod(value.Type, type) ?? FindCopyMethod(type, value.Type)) is not { } copyMethod)
        {
            return Expression.Convert(value, type);
        }
        MethodCallExpression copy =
            Expression.Call(typeof(TypeConversion), copyMethod, type.GetGenericArguments(), value);
        return Expression.Coalesce(Expression.TypeAs(value, type), Expression.Convert(copy, type));
    }

    /// <summary>Returns the method that copies a collection of one type into one of the type that it is
    /// serialized as. Returns null if these are other types.</summary>
    private static string? FindCopyMethod(Type type, Type serializedType) =>
        type.IsGenericType
            && Collections.TryGetValue(type.GetGenericTypeDefinition(), out (Type, string Copy) entry)
            && GetSerializedType(type) == serializedType
                ? entry.Copy
                : null;

    private static List<T>? ToList<T>(IEnumerable<T>? collection) =>
        collection is null ? null : [.. collection];

    private static Dictionary<TKey, TValue>? ToDictionary<TKey, TValue>(
        IEnumerable<KeyValuePair<TKey, TValue>>? collection)
        where TKey : notnull =>
        collection is null ? null : new(collection, JavaEqualityComparer<TKey>.Default);

    private static HashSet<T>? ToHashSet<T>(IEnumerable<T>? collection) =>
        collection is null ? null : new(collection, JavaEqualityComparer<T>.Default);
}
