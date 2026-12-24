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

using FlinkNet.Api.Common.Serialization;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.TypeUtils.Runtime;

namespace FlinkNet.Api.TypeUtils;

/// <summary>The type information of a type that is serialized as another type, see
/// <see cref="TypeConversion"/>. A field with such a type has the type information of the other type
/// itself.</summary>
/// <typeparam name="T">The type represented by this type information, for example <c>int?</c>.</typeparam>
/// <typeparam name="TSerialized">The type that it is serialized as, for example <c>int</c>.</typeparam>
internal sealed class ConvertedTypeInfo<T, TSerialized>(TypeInformation<TSerialized> typeInfo)
    : TypeInformation<T>
{
    internal override TypeInformation WithoutConversion => typeInfo;

    public override bool IsBasicType => typeInfo.IsBasicType;

    public override bool IsTupleType => typeInfo.IsTupleType;

    public override int Arity => typeInfo.Arity;

    public override int TotalFields => typeInfo.TotalFields;

    public override Type TypeClass => typeof(T);

    // there is no comparator that converts the values
    public override bool IsKeyType => false;

    public override IReadOnlyDictionary<string, TypeInformation?> GetGenericParameters() =>
        typeInfo.GetGenericParameters();

    public override TypeSerializer<T> CreateSerializer(ISerializerConfig config) =>
        new ConvertingSerializer<T, TSerialized>(typeInfo.CreateSerializer(config));

    public override string ToString() => typeInfo.ToString();

    public override bool Equals(object? obj) =>
        obj is ConvertedTypeInfo<T, TSerialized> other && WithoutConversion.Equals(other.WithoutConversion);

    public override int GetHashCode() => typeInfo.GetHashCode();

    public override bool CanEqual(object obj) => obj is ConvertedTypeInfo<T, TSerialized>;
}
