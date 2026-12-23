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
using FlinkNet.Api.TypeUtils;

namespace FlinkNet.Api.Common.TypeInfo;

/// <summary>
/// Non-generic base of <see cref="TypeInfoFactory{T}"/>.
///
/// <para>PORT NOTE: stands in for Java's wildcard <c>TypeInfoFactory&lt;?&gt;</c>, for factories
/// whose type is only known at runtime.</para>
/// </summary>
[Public]
public abstract class TypeInfoFactory
{
    private protected TypeInfoFactory()
    {
    }

    /// <inheritdoc cref="TypeInfoFactory{T}.CreateTypeInfo"/>
    public abstract TypeInformation CreateTypeInfo(
        Type t, IReadOnlyDictionary<string, TypeInformation?> genericParameters);
}

/// <summary>
/// Base class for implementing a type information factory. A type information factory allows for
/// plugging-in user-defined <see cref="TypeInformation{T}"/> into the Flink type system. The
/// factory will be called during the type extraction phase if the corresponding type has been
/// annotated with <see cref="TypeInfoAttribute"/>. In a hierarchy of types the closest factory
/// will be chosen while traversing upwards, however, a globally registered factory has highest
/// precedence (see <see cref="TypeExtractor.RegisterFactory"/>). A factory needs a public
/// parameterless constructor.
///
/// <para>PORT NOTE: Java's factories can return any type information, with an unchecked cast. In
/// .NET, the type information has to be that of the extracted type. A factory for a generic type,
/// or for a class and its subclasses, is generic itself. It gets the type arguments with which it
/// creates the right type information:</para>
/// <code>
/// // for Option&lt;int&gt;, this is OptionFactory&lt;int&gt;
/// class OptionFactory&lt;T&gt; : TypeInfoFactory&lt;Option&lt;T&gt;&gt;
///
/// // for Circle, a subclass of Shape, this is ShapeFactory&lt;Circle&gt;
/// class ShapeFactory&lt;T&gt; : TypeInfoFactory&lt;T&gt; where T : Shape
/// </code>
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
    /// <param name="t">the exact type the type information is created for</param>
    /// <param name="genericParameters">mapping of the generic type parameters to type information
    /// extracted with Flink's type extraction facilities; null values indicate that type
    /// information could not be extracted for this parameter. The parameters are those of the class
    /// that the factory is specified for, which can be a base class of the type.</param>
    /// <returns>type information for the type the factory is targeted for</returns>
    public abstract override TypeInformation<T> CreateTypeInfo(
        Type t, IReadOnlyDictionary<string, TypeInformation?> genericParameters);
}
