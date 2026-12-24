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

/// <summary>Type information for arrays of all other types. Their elements can be null.</summary>
/// <typeparam name="T">The type (class) of the array itself.</typeparam>
/// <typeparam name="C">The type (class) of the array component.</typeparam>
[Public]
public class ObjectArrayTypeInfo<T, C> : TypeInformation<T>
{
    internal ObjectArrayTypeInfo(TypeInformation<C> componentInfo)
    {
        ArgumentNullException.ThrowIfNull(componentInfo);
        ComponentInfo = componentInfo;
    }

    // --------------------------------------------------------------------------------------------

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
    public TypeInformation<C> ComponentInfo { get; }

    [PublicEvolving]
    public override bool IsKeyType => false;

    [PublicEvolving]
    public override TypeSerializer<T> CreateSerializer(ISerializerConfig config) =>
        (TypeSerializer<T>)(object)new GenericArraySerializer<C>(ComponentInfo.CreateSerializer(config));

    public override string ToString() => "ObjectArrayTypeInfo<" + ComponentInfo + ">";

    public override bool Equals(object? obj) =>
        obj is ObjectArrayTypeInfo<T, C> other
            && other.CanEqual(this)
            && ComponentInfo.Equals(other.ComponentInfo);

    public override bool CanEqual(object obj) => obj is ObjectArrayTypeInfo<T, C>;

    public override int GetHashCode() => HashCode.Combine(typeof(T), ComponentInfo);
}

/// <summary>Creates the <see cref="ObjectArrayTypeInfo{T, C}"/> for a component type.</summary>
[Public]
public static class ObjectArrayTypeInfo
{
    /// <summary>
    /// Creates a new <see cref="ObjectArrayTypeInfo{T, C}"/> from a <see cref="TypeInformation{T}"/> for the
    /// component type.
    ///
    /// <para>PORT NOTE: the method that gets the class of the array, too, is left out, because the component
    /// type determines this class.</para>
    /// </summary>
    [PublicEvolving]
    public static ObjectArrayTypeInfo<C[], C> GetInfoFor<C>(TypeInformation<C> componentInfo) =>
        new(componentInfo);
}
