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

/// <summary>Special <see cref="TypeInformation{T}"/> used by
/// <see cref="Common.State.MapStateDescriptor{TKey, TValue}"/>.</summary>
/// <typeparam name="TKey">The type of the keys in the map.</typeparam>
/// <typeparam name="TValue">The type of the values in the map.</typeparam>
[PublicEvolving]
public class MapTypeInfo<TKey, TValue> : TypeInformation<IDictionary<TKey, TValue>>
    where TKey : notnull
{
    /// <summary>Creates the type information of the keys and values from their types, see
    /// <see cref="TypeExtractor"/>.</summary>
    public MapTypeInfo()
        : this(
            TypeExtractor.CreateElementTypeInfo<TKey>(typeof(IDictionary<TKey, TValue>)),
            TypeExtractor.CreateElementTypeInfo<TValue>(typeof(IDictionary<TKey, TValue>)))
    {
    }

    public MapTypeInfo(TypeInformation<TKey> keyTypeInfo, TypeInformation<TValue> valueTypeInfo)
    {
        ArgumentNullException.ThrowIfNull(keyTypeInfo);
        ArgumentNullException.ThrowIfNull(valueTypeInfo);
        KeyTypeInfo = keyTypeInfo;
        ValueTypeInfo = valueTypeInfo;
    }

    // ------------------------------------------------------------------------
    //  MapTypeInfo specific properties
    // ------------------------------------------------------------------------

    /// <summary>Gets the type information for the keys in the map</summary>
    public TypeInformation<TKey> KeyTypeInfo { get; }

    /// <summary>Gets the type information for the values in the map</summary>
    public TypeInformation<TValue> ValueTypeInfo { get; }

    // ------------------------------------------------------------------------
    //  TypeInformation implementation
    // ------------------------------------------------------------------------

    public override bool IsBasicType => false;

    public override bool IsTupleType => false;

    public override int Arity => 0;

    public override int TotalFields => 1;

    public override Type TypeClass => typeof(IDictionary<TKey, TValue>);

    public override bool IsKeyType => false;

    public override TypeSerializer<IDictionary<TKey, TValue>> CreateSerializer(ISerializerConfig config) =>
        new MapSerializer<TKey, TValue>(
            KeyTypeInfo.CreateSerializer(config), ValueTypeInfo.CreateSerializer(config));

    public override string ToString() => "Map<" + KeyTypeInfo + ", " + ValueTypeInfo + ">";

    public override bool Equals(object? obj) =>
        obj is MapTypeInfo<TKey, TValue> other
            && other.CanEqual(this)
            && KeyTypeInfo.Equals(other.KeyTypeInfo)
            && ValueTypeInfo.Equals(other.ValueTypeInfo);

    public override int GetHashCode() => 31 * KeyTypeInfo.GetHashCode() + ValueTypeInfo.GetHashCode();

    public override bool CanEqual(object obj) => obj?.GetType() == GetType();
}
