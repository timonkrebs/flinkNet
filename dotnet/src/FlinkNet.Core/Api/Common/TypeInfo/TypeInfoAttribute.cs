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
/// Attribute for specifying a corresponding <see cref="TypeInfoFactory{T}"/> that can produce
/// <see cref="TypeInformation{T}"/> for the annotated type. In a hierarchy of types the closest
/// attribute that defines a factory will be chosen while traversing upwards, however, a globally
/// registered factory has highest precedence (see <see cref="TypeExtractor.RegisterFactory"/>).
///
/// <para>The attribute can also be put on a field or property of a POJO. Its factory then takes
/// precedence over any factory for the type of the field.</para>
/// </summary>
/// <param name="value">The class of the factory. The factory of a generic type is generic itself, for
/// example <c>[TypeInfo(typeof(OptionFactory&lt;&gt;))]</c>, see <see cref="TypeInfoFactory{T}"/>.</param>
[Public]
[AttributeUsage(
    AttributeTargets.Class | AttributeTargets.Struct | AttributeTargets.Interface | AttributeTargets.Enum
        | AttributeTargets.Field | AttributeTargets.Property,
    Inherited = false)]
public sealed class TypeInfoAttribute(Type value) : Attribute
{
    /// <summary>The class of the factory.</summary>
    public Type Value { get; } = value;
}
