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
using FlinkNet.Api.TypeUtils;
using FlinkNet.Util;

namespace FlinkNet.Api.Common.Serialization;

/// <summary>
/// The deserialization schema describes how to turn the byte messages delivered by certain data sources (for
/// example Apache Kafka) into data types that are processed by Flink.
///
/// <para>In addition, the schema describes the produced type
/// (<see cref="IResultTypeQueryable{T}.ProducedType"/>), which lets Flink create internal serializers and
/// structures to handle the type.</para>
///
/// <para><b>Note:</b> In most cases, one should start from <see cref="AbstractDeserializationSchema{T}"/>,
/// which takes care of producing the return type information automatically.</para>
/// </summary>
/// <typeparam name="T">The type created by the deserialization schema.</typeparam>
[Public]
public interface IDeserializationSchema<T> : IResultTypeQueryable<T>
{
    /// <summary>
    /// Initialization method for the schema. It is called before the actual working method
    /// <see cref="Deserialize(byte[])"/> and thus suitable for one time setup work.
    ///
    /// <para>The provided <see cref="DeserializationSchema.IInitializationContext"/> can be used to access
    /// additional features such as e.g. registering user metrics.</para>
    /// </summary>
    /// <param name="context">Contextual information that can be used during initialization.</param>
    [PublicEvolving]
    void Open(DeserializationSchema.IInitializationContext context)
    {
    }

    /// <summary>
    /// Deserializes the byte message.
    /// </summary>
    /// <param name="message">The message, as a byte array.</param>
    /// <returns>The deserialized message as an object (null if the message cannot be deserialized).</returns>
    T? Deserialize(byte[] message);

    /// <summary>
    /// Deserializes the byte message.
    ///
    /// <para>Can output multiple records through the <see cref="ICollector{T}"/>. Note that number and size
    /// of the produced records should be relatively small. Depending on the source implementation, records
    /// can be buffered in memory or collecting records might delay emitting checkpoint barrier.</para>
    ///
    /// <para>PORT NOTE: a value type such as <c>long</c> has no null, so
    /// <see cref="Deserialize(byte[])"/> cannot skip a message. Implement this method instead to do
    /// that.</para>
    /// </summary>
    /// <param name="message">The message, as a byte array.</param>
    /// <param name="output">The collector to put the resulting messages.</param>
    [PublicEvolving]
    void Deserialize(byte[] message, ICollector<T> output)
    {
        if (Deserialize(message) is { } element)
        {
            output.Collect(element);
        }
    }

    /// <summary>
    /// Method to decide whether the element signals the end of the stream. If true is returned the element
    /// won't be emitted.
    /// </summary>
    /// <param name="nextElement">The element to test for the end-of-stream signal.</param>
    /// <returns>True, if the element signals end of stream, false otherwise.</returns>
    bool IsEndOfStream(T nextElement);
}
