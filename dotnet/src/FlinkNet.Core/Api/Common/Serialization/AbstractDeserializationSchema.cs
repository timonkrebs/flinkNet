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
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Util;

namespace FlinkNet.Api.Common.Serialization;

/// <summary>
/// The deserialization schema describes how to turn the byte messages delivered by certain data sources (for
/// example Apache Kafka) into data types that are processed by Flink.
///
/// <para>This base variant of the deserialization schema produces the type information automatically by
/// extracting it from the type argument. To write a deserialization schema for a specific type, simply extend
/// this class and declare the type in the class signature:</para>
///
/// <code>
/// public class MyDeserializationSchema : AbstractDeserializationSchema&lt;MyType&gt;
/// {
///     public override MyType Deserialize(byte[] message)
///     {
///         ...
///     }
/// }
/// </code>
///
/// <para>PORT NOTE: this works for a generic schema (<c>MyGenericSchema&lt;T&gt;</c>) as well, because .NET
/// knows the type arguments at runtime. Therefore, the constructors with a <c>Class</c> and a <c>TypeHint</c>
/// are left out.</para>
/// </summary>
/// <typeparam name="T">The type created by the deserialization schema.</typeparam>
[PublicEvolving]
public abstract class AbstractDeserializationSchema<T> : IDeserializationSchema<T>
{
    private readonly TypeInformation<T> _type;

    /// <summary>Creates a new schema that determines the type information of <typeparamref name="T"/>
    /// itself.</summary>
    /// <exception cref="Functions.InvalidTypesException">Thrown if there is no type information for
    /// <typeparamref name="T"/>. In that case, pass it to the other constructor.</exception>
    protected AbstractDeserializationSchema()
        : this(TypeInformation.Of<T>())
    {
    }

    /// <summary>
    /// Creates a new schema that returns the given type information for the produced type.
    /// </summary>
    /// <param name="typeInfo">The type information for the produced type.</param>
    protected AbstractDeserializationSchema(TypeInformation<T> typeInfo)
    {
        ArgumentNullException.ThrowIfNull(typeInfo);
        _type = typeInfo;
    }

    /// <inheritdoc/>
    [PublicEvolving]
    public virtual void Open(DeserializationSchema.IInitializationContext context)
    {
    }

    /// <inheritdoc/>
    public abstract T? Deserialize(byte[] message);

    /// <inheritdoc/>
    [PublicEvolving]
    public virtual void Deserialize(byte[] message, ICollector<T> output)
    {
        if (Deserialize(message) is { } element)
        {
            output.Collect(element);
        }
    }

    /// <summary>
    /// Method to decide whether the element signals the end of the stream. If true is returned the element
    /// won't be emitted.
    ///
    /// <para>This default implementation returns always false, meaning the stream is interpreted to be
    /// unbounded.</para>
    /// </summary>
    /// <param name="nextElement">The element to test for the end-of-stream signal.</param>
    /// <returns>True, if the element signals end of stream, false otherwise.</returns>
    public virtual bool IsEndOfStream(T nextElement) => false;

    /// <summary>Gets the type produced by this deserializer. This is the type that was passed to the
    /// constructor, or inferred (if the default constructor was called).</summary>
    public virtual TypeInformation<T> ProducedType => _type;
}
