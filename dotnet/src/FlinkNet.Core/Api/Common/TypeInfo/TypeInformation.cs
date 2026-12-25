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

using System.Collections.ObjectModel;
using FlinkNet.Annotations;
using FlinkNet.Api.Common.Serialization;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.TypeUtils;

namespace FlinkNet.Api.Common.TypeInfo;

/// <summary>
/// Non-generic base of <see cref="TypeInformation{T}"/>, with everything that does not depend on
/// the represented type.
///
/// <para>PORT NOTE: stands in for Java's wildcard <c>TypeInformation&lt;?&gt;</c>, which type
/// information factories and composite types use for the type information of their
/// parameters and fields.</para>
/// </summary>
[Public]
public abstract class TypeInformation
{
    private protected TypeInformation()
    {
    }

    /// <summary>
    /// Creates the type information of a type: a basic type, an enum, an
    /// <see cref="FlinkNet.Types.IValue"/> type, a tuple, an array or a collection of supported types, a
    /// POJO (see <see cref="PojoTypeInfo{T}"/>), or a type with a <see cref="TypeInfoFactory{T}"/>. See
    /// <see cref="TypeExtractor"/> for the supported collections. For a <see cref="FlinkNet.Types.Row"/>,
    /// use <see cref="Types.Row"/> to specify the types of its fields.
    ///
    /// <para>PORT NOTE: Java needs a <c>TypeHint</c> for generic types, because they are erased at
    /// runtime. In .NET, <c>TypeInformation.Of&lt;Tuple2&lt;int, string&gt;&gt;()</c> is enough. For
    /// the same reason, the exception is that of the type extraction, and not one that asks for a
    /// <c>TypeHint</c>.</para>
    /// </summary>
    /// <typeparam name="T">The type.</typeparam>
    /// <exception cref="Functions.InvalidTypesException">If the type is not supported.</exception>
    public static TypeInformation<T> Of<T>() => TypeExtractor.CreateTypeInfo<T>();

    /// <summary>The type information of the other type, if values of this type are serialized as another
    /// type (see <see cref="ConvertedTypeInfo{T, TSerialized}"/>); otherwise itself.</summary>
    internal virtual TypeInformation WithoutConversion => this;

    /// <summary>
    /// Checks if this type information represents a basic type. Basic types are defined in
    /// <see cref="BasicTypeInfo"/> and are primitives, Strings, ...
    /// </summary>
    /// <value>True, if this type information describes a basic type, false otherwise.</value>
    [PublicEvolving]
    public abstract bool IsBasicType { get; }

    /// <summary>Checks if this type information represents a Tuple type.</summary>
    /// <value>True, if this type information describes a tuple type, false otherwise.</value>
    [PublicEvolving]
    public abstract bool IsTupleType { get; }

    /// <summary>Gets the arity of this type - the number of fields without nesting.</summary>
    [PublicEvolving]
    public abstract int Arity { get; }

    /// <summary>
    /// Gets the number of logical fields in this type. This includes its nested and transitively
    /// nested fields, in the case of composite types.
    /// </summary>
    /// <value>The number of logical fields in this type</value>
    [PublicEvolving]
    public abstract int TotalFields { get; }

    /// <summary>Gets the type represented by this type information.</summary>
    [PublicEvolving]
    public abstract Type TypeClass { get; }

    /// <summary>
    /// Returns the type information of the type parameters of a generic type, by the name of the
    /// parameter. For example, <c>Tuple2</c> returns its field types as <c>T0</c> and <c>T1</c>.
    ///
    /// <para>PORT NOTE: Java's type extraction needs this to deduce type information from an input
    /// type. The port does not, because generic types exist at runtime.</para>
    /// </summary>
    /// <returns>The type parameters. Parameters can be missing, or be null if their type is not
    /// known.</returns>
    [PublicEvolving]
    public virtual IReadOnlyDictionary<string, TypeInformation?> GetGenericParameters() =>
        ReadOnlyDictionary<string, TypeInformation?>.Empty;

    /// <summary>
    /// Checks whether this type can be used as a key. As a bare minimum, types have to be
    /// hashable and comparable to be keys.
    /// </summary>
    [PublicEvolving]
    public abstract bool IsKeyType { get; }

    /// <summary>
    /// Checks whether this type can be used as a key for sorting. The order produced by sorting
    /// this type must be meaningful.
    /// </summary>
    [PublicEvolving]
    public virtual bool IsSortKeyType => IsKeyType;

    /// <summary>Creates a serializer for the type.</summary>
    /// <param name="config">The config used to parameterize the serializer.</param>
    /// <returns>A serializer for this type.</returns>
    [PublicEvolving]
    public abstract TypeSerializer CreateSerializer(ISerializerConfig config);

    public abstract override string ToString();

    public abstract override bool Equals(object? obj);

    public abstract override int GetHashCode();

    /// <summary>
    /// Returns true if the given object can be equaled with this object. If not, it returns
    /// false.
    /// </summary>
    /// <param name="obj">Object which wants to take part in the equality relation</param>
    /// <returns>true if obj can be equaled with this, otherwise false</returns>
    public abstract bool CanEqual(object obj);
}

/// <summary>
/// TypeInformation is the core class of Flink's type system. Flink requires a type information
/// for all types that are used as input or return type of a user function. This type information
/// class acts as the tool to generate serializers and comparators, and to perform semantic checks
/// such as whether the fields that are used as join/grouping keys actually exist.
///
/// <para>The type information also bridges between the programming languages object model and a
/// logical flat schema. It maps fields from the types to columns (fields) in a flat schema. Not
/// all fields from a type are mapped to a separate field in the flat schema and often, entire
/// types are mapped to one field.</para>
/// </summary>
/// <typeparam name="T">The type represented by this type information.</typeparam>
[Public]
public abstract class TypeInformation<T> : TypeInformation
{
    /// <inheritdoc/>
    [PublicEvolving]
    public abstract override TypeSerializer<T> CreateSerializer(ISerializerConfig config);
}
