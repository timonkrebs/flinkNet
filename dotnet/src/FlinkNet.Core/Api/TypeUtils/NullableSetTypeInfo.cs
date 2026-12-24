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
using FlinkNet.Api.TypeUtils.Runtime;

namespace FlinkNet.Api.TypeUtils;

/// <summary>A <see cref="TypeInformation{T}"/> for sets, accepting null collection and null
/// elements.</summary>
/// <typeparam name="T">The type of the elements in the set.</typeparam>
[PublicEvolving]
public class NullableSetTypeInfo<T> : SetTypeInfo<T>
{
    /// <inheritdoc/>
    public NullableSetTypeInfo()
    {
    }

    public NullableSetTypeInfo(TypeInformation<T> elementTypeInfo)
        : base(elementTypeInfo)
    {
    }

    // SetSerializer supports null elements itself
    public override TypeSerializer<ISet<T>> CreateSerializer(ISerializerConfig config) =>
        NullableSerializer.Wrap(base.CreateSerializer(config), false);

    public override string ToString() => "NullableSet<" + ElementTypeInfo + ">";
}
