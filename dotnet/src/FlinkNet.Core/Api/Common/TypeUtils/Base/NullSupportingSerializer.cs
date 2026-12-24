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

using System.Diagnostics.CodeAnalysis;
using FlinkNet.Annotations;
using FlinkNet.Core.Memory;

namespace FlinkNet.Api.Common.TypeUtils.Base;

/// <summary>
/// Base class for the serializers of value types that stand in for a class in Java, as <c>decimal</c> does
/// for <c>BigDecimal</c>. Java's serializers also write null, in a form that no value has.
///
/// <para>PORT NOTE: here, only a nullable type such as <c>decimal?</c> can be null. It is serialized with
/// the serializer of <c>decimal</c>, so that both have the same format as in Java. Unlike the serializer
/// itself, its callers know whether null is possible, and use <see cref="SerializeNull"/> and
/// <see cref="TryDeserialize"/>.</para>
/// </summary>
/// <typeparam name="T">The type serialized by the serializer, a value type.</typeparam>
[Internal]
public abstract class NullSupportingSerializer<T> : TypeSerializerSingleton<T>
{
    public override bool IsImmutableType => true;

    public override T Copy(T from) => from;

    public override T Copy(T from, T reuse) => from;

    /// <summary>Writes null in place of a value.</summary>
    public abstract void SerializeNull(IDataOutputView target);

    /// <summary>Reads a value that can be null.</summary>
    /// <returns>Whether the value is not null.</returns>
    public abstract bool TryDeserialize(IDataInputView source, [MaybeNullWhen(false)] out T value);

    /// <inheritdoc/>
    /// <exception cref="IOException">If the value is null.</exception>
    public override T Deserialize(IDataInputView source) =>
        TryDeserialize(source, out T? value)
            ? value
            : throw new IOException(
                "The serialized value is null, which the non-nullable value type " + typeof(T)
                    + " cannot represent; use a nullable value type instead.");

    public override T Deserialize(T reuse, IDataInputView source) => Deserialize(source);
}
