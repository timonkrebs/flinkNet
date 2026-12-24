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

namespace FlinkNet.Api.TypeUtils;

/// <summary>A <see cref="TypeInformation{T}"/> for multisets: maps from each element to its number of
/// occurrences.</summary>
/// <typeparam name="T">The type of the elements in the Multiset.</typeparam>
[PublicEvolving]
public sealed class MultisetTypeInfo<T> : MapTypeInfo<T, int>
    where T : notnull
{
    /// <summary>Creates the type information of the elements from their type, see
    /// <see cref="TypeExtractor"/>.</summary>
    public MultisetTypeInfo()
    {
    }

    public MultisetTypeInfo(TypeInformation<T> elementTypeInfo)
        : base(elementTypeInfo, BasicTypeInfo.IntTypeInfo)
    {
    }

    // ------------------------------------------------------------------------
    //  MultisetTypeInfo specific properties
    // ------------------------------------------------------------------------

    /// <summary>Gets the type information for the elements contained in the Multiset</summary>
    public TypeInformation<T> ElementTypeInfo => KeyTypeInfo;

    public override string ToString() => "Multiset<" + ElementTypeInfo + ">";
}

/// <summary>Creates the <see cref="MultisetTypeInfo{T}"/> for an element type.</summary>
[PublicEvolving]
public static class MultisetTypeInfo
{
    [PublicEvolving]
    public static MultisetTypeInfo<C> GetInfoFor<C>(TypeInformation<C> componentInfo)
        where C : notnull =>
        new(componentInfo);
}
