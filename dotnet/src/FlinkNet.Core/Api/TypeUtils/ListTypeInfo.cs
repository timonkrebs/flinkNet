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
using FlinkNet.Api.Common.Serialization;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Common.TypeUtils.Base;

namespace FlinkNet.Api.TypeUtils;

/// <summary>A <see cref="TypeInformation{T}"/> for lists.</summary>
/// <typeparam name="T">The type of the elements in the list.</typeparam>
[PublicEvolving]
public class ListTypeInfo<T> : TypeInformation<IList<T>>
{
    /// <summary>Creates the type information of the elements from their type, see
    /// <see cref="TypeExtractor"/>.</summary>
    public ListTypeInfo()
        : this(TypeExtractor.CreateElementTypeInfo<T>(typeof(IList<T>)))
    {
    }

    public ListTypeInfo(TypeInformation<T> elementTypeInfo)
    {
        ArgumentNullException.ThrowIfNull(elementTypeInfo);
        ElementTypeInfo = elementTypeInfo;
    }

    // ------------------------------------------------------------------------
    //  ListTypeInfo specific properties
    // ------------------------------------------------------------------------

    /// <summary>Gets the type information for the elements contained in the list</summary>
    public TypeInformation<T> ElementTypeInfo { get; }

    // ------------------------------------------------------------------------
    //  TypeInformation implementation
    // ------------------------------------------------------------------------

    public override bool IsBasicType => false;

    public override bool IsTupleType => false;

    public override int Arity => 0;

    // similar as arrays, the lists are "opaque" to the direct field addressing logic
    // since the list's elements are not addressable, we do not expose them
    public override int TotalFields => 1;

    public override Type TypeClass => typeof(IList<T>);

    public override bool IsKeyType => false;

    public override TypeSerializer<IList<T>> CreateSerializer(ISerializerConfig config) =>
        new ListSerializer<T>(ElementTypeInfo.CreateSerializer(config));

    // ------------------------------------------------------------------------

    public override string ToString() => "List<" + ElementTypeInfo + ">";

    public override bool Equals(object? obj) =>
        obj is ListTypeInfo<T> other
            && other.CanEqual(this)
            && ElementTypeInfo.Equals(other.ElementTypeInfo);

    public override int GetHashCode() => 31 * ElementTypeInfo.GetHashCode() + 1;

    public override bool CanEqual(object obj) => obj?.GetType() == GetType();
}
