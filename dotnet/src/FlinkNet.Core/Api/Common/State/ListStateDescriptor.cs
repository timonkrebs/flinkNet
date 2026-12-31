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
using FlinkNet.Api.Common.Functions;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Api.TypeUtils;

namespace FlinkNet.Api.Common.State;

/// <summary>
/// A <see cref="StateDescriptor{TState, T}"/> for <see cref="IListState{T}"/>. This can be used to create
/// state where the type is a list that can be appended and iterated over.
///
/// <para>Using <c>IListState</c> is typically more efficient than manually maintaining a list in a
/// <see cref="IValueState{T}"/>, because the backing implementation can support efficient appends, rather
/// than replacing the full list on write.</para>
///
/// <para>To create keyed list state (on a KeyedStream), use
/// <see cref="IRuntimeContext.GetListState{T}(ListStateDescriptor{T})"/>.</para>
/// </summary>
/// <typeparam name="T">The type of the values that can be added to the list state.</typeparam>
[PublicEvolving]
public class ListStateDescriptor<T> : StateDescriptor<IListState<T>, IList<T>>
{
    /// <summary>Creates a new <c>ListStateDescriptor</c> with the given name.</summary>
    /// <param name="name">The (unique) name for the state.</param>
    /// <exception cref="Functions.InvalidTypesException">If the type of the elements is not
    /// supported.</exception>
    public ListStateDescriptor(string name)
        : base(name, new ListTypeInfo<T>())
    {
    }

    /// <summary>Creates a new <c>ListStateDescriptor</c> with the given name and list element
    /// type.</summary>
    /// <param name="name">The (unique) name for the state.</param>
    /// <param name="elementTypeInfo">The type of the elements in the state.</param>
    public ListStateDescriptor(string name, TypeInformation<T> elementTypeInfo)
        : base(name, new ListTypeInfo<T>(elementTypeInfo))
    {
    }

    /// <summary>Creates a new <c>ListStateDescriptor</c> with the given name and list element
    /// type.</summary>
    /// <param name="name">The (unique) name for the state.</param>
    /// <param name="typeSerializer">The type serializer for the list values.</param>
    public ListStateDescriptor(string name, TypeSerializer<T> typeSerializer)
        : base(name, new ListSerializer<T>(typeSerializer))
    {
    }

    /// <summary>Gets the serializer for the elements contained in the list.</summary>
    /// <returns>The serializer for the elements in the list.</returns>
    /// <inheritdoc cref="StateDescriptor{TState, T}.GetSerializer" path="/exception"/>
    public TypeSerializer<T> GetElementSerializer() =>
        // call GetSerializer() here to get the initialization check and proper error message
        GetSerializer() is ListSerializer<T> serializer
            ? serializer.ElementSerializer
            : throw new InvalidOperationException("Unexpected serializer type.");

    public override StateType Type => StateType.List;

    internal override TResult Accept<TResult>(IStateDescriptorVisitor<TResult> visitor) =>
        visitor.VisitList(this);
}
