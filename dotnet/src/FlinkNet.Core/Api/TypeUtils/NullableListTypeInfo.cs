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

/// <summary>A <see cref="TypeInformation{T}"/> for lists, accepting null collection and null
/// elements.</summary>
/// <typeparam name="T">The type of the elements in the list.</typeparam>
[PublicEvolving]
public class NullableListTypeInfo<T> : ListTypeInfo<T>
{
    /// <inheritdoc/>
    public NullableListTypeInfo()
    {
    }

    public NullableListTypeInfo(TypeInformation<T> elementTypeInfo)
        : base(elementTypeInfo)
    {
    }

    public override TypeSerializer<IList<T>> CreateSerializer(ISerializerConfig config)
    {
        // ListSerializer does not support null elements
        TypeSerializer<T> elementTypeSerializer =
            NullableSerializer.Wrap(ElementTypeInfo.CreateSerializer(config), false);
        return NullableSerializer.Wrap(new ListSerializer<T>(elementTypeSerializer), false);
    }

    public override string ToString() => "NullableList<" + ElementTypeInfo + ">";
}
