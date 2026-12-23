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
using FlinkNet.Api.Common.TypeUtils;

namespace FlinkNet.Api.Common.TypeInfo;

/// <summary>
/// Non-generic base of <see cref="IAtomicType{T}"/>.
///
/// <para>PORT NOTE: stands in for Java's wildcard <c>AtomicType&lt;?&gt;</c>, with which composite
/// types create the comparators of their fields.</para>
/// </summary>
[Public]
public interface IAtomicType
{
    /// <inheritdoc cref="IAtomicType{T}.CreateComparator"/>
    TypeComparator CreateComparator(bool sortOrderAscending, ExecutionConfig executionConfig);
}

/// <summary>
/// An atomic type is a type that is treated as one indivisible unit and where the entire type acts
/// as a key. The atomic type defines the method to create a comparator for this type as a key.
/// Example atomic types are the basic types (int, long, String, ...) and comparable custom
/// classes.
///
/// <para>In contrast to atomic types are composite types, where the type information is aware of
/// the individual fields and individual fields may be used as a key.</para>
/// </summary>
/// <typeparam name="T">The type that is treated as one unit.</typeparam>
[Public]
public interface IAtomicType<T> : IAtomicType
{
    /// <summary>Creates a comparator for this type.</summary>
    /// <param name="sortOrderAscending">True, if the comparator should define the order to be
    /// ascending, false, if the comparator should define the order to be descending.</param>
    /// <param name="executionConfig">The config from which the comparator will be parametrized.
    /// Parametrization includes for example registration of class tags for frameworks like
    /// Kryo.</param>
    /// <returns>A comparator for this type.</returns>
    new TypeComparator<T> CreateComparator(bool sortOrderAscending, ExecutionConfig executionConfig);

    TypeComparator IAtomicType.CreateComparator(
        bool sortOrderAscending, ExecutionConfig executionConfig) =>
        CreateComparator(sortOrderAscending, executionConfig);
}
