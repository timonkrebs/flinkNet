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

namespace FlinkNet.Api.TypeUtils.Runtime;

/// <summary>
/// Converts values between a type and the type that they are serialized as: <c>int?</c> is serialized as
/// <c>int</c>.
///
/// <para>PORT NOTE: has no counterpart in Java, where <c>Integer</c> and <c>int</c> have the same
/// serializer. In .NET, a serializer is for exactly one type.</para>
/// </summary>
internal static class TypeConversion
{
    /// <summary>Returns the type that the values of a type are serialized as. For most types, this is the
    /// type itself.</summary>
    public static Type GetSerializedType(Type type) => Nullable.GetUnderlyingType(type) ?? type;

    /// <summary>Creates a function that converts between a type and the type that it is serialized
    /// as.</summary>
    public static Func<TFrom, TTo> Compile<TFrom, TTo>()
    {
        ParameterExpression value = Expression.Parameter(typeof(TFrom));
        return Expression.Lambda<Func<TFrom, TTo>>(Convert(value, typeof(TTo)), value).Compile();
    }

    /// <summary>Converts a value between a type and the type that it is serialized as.</summary>
    public static Expression Convert(Expression value, Type type) => Expression.Convert(value, type);
}
