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
using FlinkNet.Configuration;

namespace FlinkNet.Api.Common.Serialization;

/// <summary>
/// A config to define the behavior for serializers in Flink job, it manages the registered types
/// and serializers. The config is created from job configuration and used by Flink to create
/// serializers for data types.
///
/// <para>PORT NOTE: Java also registers types and serializers for Kryo, a Java library without a
/// .NET counterpart. Those members are left out. The Kryo switches are kept, because
/// configuration files can contain them.</para>
/// </summary>
[PublicEvolving]
public interface ISerializerConfig
{
    /// <summary>Returns the registered POJO types, in the order in which they were
    /// registered.</summary>
    IReadOnlyList<Type> RegisteredPojoTypes { get; }

    /// <summary>Returns the registered type info factories: the <see cref="TypeInfoFactory{T}"/>
    /// class for each type.</summary>
    IReadOnlyDictionary<Type, Type> RegisteredTypeInfoFactories { get; }

    /// <summary>
    /// Checks whether generic types are supported. Generic types are types that go through Kryo
    /// during serialization.
    ///
    /// <para>Generic types are enabled by default.</para>
    /// </summary>
    bool HasGenericTypesDisabled { get; }

    /// <summary>Returns whether Kryo is the serializer for POJOs.</summary>
    bool IsForceKryoEnabled { get; }

    /// <summary>Returns whether the Apache Avro is the serializer for POJOs.</summary>
    bool IsForceAvroEnabled { get; }

    /// <summary>
    /// Returns whether forces Flink to register Apache Avro classes in Kryo serializer; null if
    /// this is not configured (Java: <c>TernaryBoolean.UNDEFINED</c>).
    /// </summary>
    bool? IsForceKryoAvroEnabled { get; }

    /// <summary>
    /// Sets all relevant options contained in the <see cref="IReadableConfig"/> such as e.g.
    /// <see cref="PipelineOptions.ForceKryo"/>.
    ///
    /// <para>It will change the value of a setting only if a corresponding option was set in the
    /// <paramref name="configuration"/>. If a key is not present, the current value of a field
    /// will remain untouched.</para>
    /// </summary>
    /// <param name="configuration">a configuration to read the values from</param>
    void Configure(IReadableConfig configuration);

    /// <summary>Returns an independent copy of this config.</summary>
    ISerializerConfig Copy();
}
