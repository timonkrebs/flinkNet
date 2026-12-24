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
using FlinkNet.Api.Common;
using FlinkNet.Api.Common.Serialization;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Common.TypeUtils.Base;

namespace FlinkNet.Api.TypeUtils;

/// <summary>A <see cref="TypeInformation{T}"/> for enums (see <see cref="EnumSerializer{T}"/>).</summary>
/// <typeparam name="T">The type represented by this type information.</typeparam>
[Public]
public class EnumTypeInfo<T> : TypeInformation<T>, IAtomicType<T>
    where T : struct, Enum
{
    [PublicEvolving]
    public EnumTypeInfo()
    {
    }

    /// <inheritdoc/>
    [PublicEvolving]
    public TypeComparator<T> CreateComparator(bool sortOrderAscending, ExecutionConfig executionConfig) =>
        new EnumComparator<T>(sortOrderAscending);

    [PublicEvolving]
    public override bool IsBasicType => false;

    [PublicEvolving]
    public override bool IsTupleType => false;

    [PublicEvolving]
    public override int Arity => 1;

    [PublicEvolving]
    public override int TotalFields => 1;

    [PublicEvolving]
    public override Type TypeClass => typeof(T);

    [PublicEvolving]
    public override bool IsKeyType => true;

    /// <inheritdoc/>
    /// <exception cref="ArgumentException">If the enum has no constants.</exception>
    [PublicEvolving]
    public override TypeSerializer<T> CreateSerializer(ISerializerConfig config) => new EnumSerializer<T>();

    // --------------------------------------------------------------------------------------------
    //  Standard utils
    // --------------------------------------------------------------------------------------------

    public override string ToString() => "EnumTypeInfo<" + typeof(T) + ">";

    public override int GetHashCode() => typeof(T).GetHashCode();

    public override bool CanEqual(object obj) => obj is EnumTypeInfo<T>;

    public override bool Equals(object? obj) => obj is EnumTypeInfo<T> other && other.CanEqual(this);
}
