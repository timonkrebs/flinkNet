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

namespace FlinkNet.Api.Common.TypeInfo;

/// <summary>
/// Non-generic base of <see cref="TypeInfoFactory{T}"/>.
///
/// <para>PORT NOTE: stands in for Java's wildcard <c>TypeInfoFactory&lt;?&gt;</c>, which the
/// serializer config checks registered factory classes against.</para>
/// </summary>
[Public]
public abstract class TypeInfoFactory
{
    private protected TypeInfoFactory()
    {
    }
}

/// <summary>
/// Base class for implementing a type information factory. A type information factory allows for
/// plugging-in user-defined <see cref="TypeInformation{T}"/> into the Flink type system. In a
/// hierarchy of types the closest factory will be chosen while traversing upwards.
///
/// <para>PORT NOTE: Java's <c>TypeExtractor</c> calls the factories and also finds them through
/// the <c>@TypeInfo</c> annotation. Neither is ported yet, so factories can be registered in the
/// serializer config but are not called.</para>
/// </summary>
/// <typeparam name="T">type for which <see cref="TypeInformation{T}"/> is created</typeparam>
[Public]
public abstract class TypeInfoFactory<T> : TypeInfoFactory
{
    /// <summary>
    /// Creates type information for the type the factory is targeted for. The parameters provide
    /// additional information about the type itself as well as the type's generic type
    /// parameters.
    /// </summary>
    /// <param name="t">the exact type the type information is created for; might also be a
    /// subclass of <typeparamref name="T"/></param>
    /// <param name="genericParameters">mapping of the type's generic type parameters to type
    /// information extracted with Flink's type extraction facilities; null values indicate that
    /// type information could not be extracted for this parameter</param>
    /// <returns>type information for the type the factory is targeted for</returns>
    public abstract TypeInformation<T> CreateTypeInfo(
        Type t, IReadOnlyDictionary<string, TypeInformation?> genericParameters);
}
