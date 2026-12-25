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

namespace FlinkNet.Api.Common.Serialization;

/// <summary>
/// The serialization schema describes how to turn a data object into a different serialized representation.
/// Most data sinks (for example Apache Kafka) require the data to be handed to them in a specific format
/// (for example as byte strings).
/// </summary>
/// <typeparam name="T">The type to be serialized.</typeparam>
[Public]
public interface ISerializationSchema<in T>
{
    /// <summary>
    /// Initialization method for the schema. It is called before the actual working method
    /// <see cref="Serialize"/> and thus suitable for one time setup work.
    ///
    /// <para>The provided <see cref="SerializationSchema.IInitializationContext"/> can be used to access
    /// additional features such as e.g. registering user metrics.</para>
    /// </summary>
    /// <param name="context">Contextual information that can be used during initialization.</param>
    [PublicEvolving]
    void Open(SerializationSchema.IInitializationContext context)
    {
    }

    /// <summary>
    /// Serializes the incoming element to a specified type.
    /// </summary>
    /// <param name="element">The incoming element to be serialized.</param>
    /// <returns>The serialized element.</returns>
    byte[] Serialize(T element);
}
