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

namespace FlinkNet.Runtime.State;

/// <summary><see cref="TypeInformation{T}"/> for <see cref="VoidNamespace"/>.</summary>
[Public]
public class VoidNamespaceTypeInfo : TypeInformation<VoidNamespace>
{
    public static readonly VoidNamespaceTypeInfo Instance = new();

    public override bool IsBasicType => false;

    public override bool IsTupleType => false;

    public override int Arity => 0;

    public override int TotalFields => 1;

    public override Type TypeClass => typeof(VoidNamespace);

    public override bool IsKeyType => false;

    public override TypeSerializer<VoidNamespace> CreateSerializer(ISerializerConfig config) =>
        VoidNamespaceSerializer.Instance;

    public override string ToString() => nameof(VoidNamespaceTypeInfo);

    public override bool Equals(object? obj) => obj is VoidNamespaceTypeInfo;

    public override int GetHashCode() => 0;

    public override bool CanEqual(object obj) => obj is VoidNamespaceTypeInfo;
}
