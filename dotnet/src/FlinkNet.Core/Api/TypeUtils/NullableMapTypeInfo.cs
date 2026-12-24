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
using FlinkNet.Api.TypeUtils.Runtime;

namespace FlinkNet.Api.TypeUtils;

/// <summary>
/// A <see cref="TypeInformation{T}"/> for maps, accepting null collection and null key/values.
///
/// <para>PORT NOTE: the format allows null keys, but .NET's dictionaries do not, see
/// <see cref="MapSerializer{TKey, TValue}"/>.</para>
/// </summary>
/// <typeparam name="TKey">The type of the keys in the map.</typeparam>
/// <typeparam name="TValue">The type of the values in the map.</typeparam>
[PublicEvolving]
public class NullableMapTypeInfo<TKey, TValue> : MapTypeInfo<TKey, TValue>
    where TKey : notnull
{
    /// <inheritdoc/>
    public NullableMapTypeInfo()
    {
    }

    public NullableMapTypeInfo(TypeInformation<TKey> keyTypeInfo, TypeInformation<TValue> valueTypeInfo)
        : base(keyTypeInfo, valueTypeInfo)
    {
    }

    public override TypeSerializer<IDictionary<TKey, TValue>> CreateSerializer(ISerializerConfig config)
    {
        // MapSerializer does not support null key
        TypeSerializer<TKey> keyTypeSerializer =
            NullableSerializer.Wrap(KeyTypeInfo.CreateSerializer(config), false);
        TypeSerializer<TValue> valueTypeSerializer = ValueTypeInfo.CreateSerializer(config);
        return NullableSerializer.Wrap(
            new MapSerializer<TKey, TValue>(keyTypeSerializer, valueTypeSerializer), false);
    }

    public override string ToString() => "NullableMap<" + KeyTypeInfo + ", " + ValueTypeInfo + ">";
}
