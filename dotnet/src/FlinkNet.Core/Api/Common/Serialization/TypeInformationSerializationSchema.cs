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
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Core.Memory;
using FlinkNet.Util;

namespace FlinkNet.Api.Common.Serialization;

/// <summary>
/// A serialization and deserialization schema that uses Flink's serialization stack to transform typed from
/// and to byte arrays.
/// </summary>
/// <typeparam name="T">The type to be serialized.</typeparam>
[Public]
public class TypeInformationSerializationSchema<T> : AbstractDeserializationSchema<T>, ISerializationSchema<T>
{
    private readonly TypeSerializer<T> _serializer;

    // The reusable output serialization buffer.
    private readonly DataOutputSerializer _output = new(16);

    // The reusable input deserialization buffer.
    private readonly DataInputDeserializer _input = new();

    /// <summary>
    /// Creates a new de-/serialization schema for the given type.
    /// </summary>
    /// <param name="typeInfo">The type information for the type de-/serialized by this schema.</param>
    /// <param name="config">The execution config, which is used to parametrize the type serializers.</param>
    public TypeInformationSerializationSchema(TypeInformation<T> typeInfo, ExecutionConfig config)
        : base(typeInfo)
    {
        ArgumentNullException.ThrowIfNull(config);
        _serializer = typeInfo.CreateSerializer(config.SerializerConfig);
    }

    /// <summary>
    /// Creates a new de-/serialization schema for the given type.
    /// </summary>
    /// <param name="typeInfo">The type information for the type de-/serialized by this schema.</param>
    /// <param name="serializer">The serializer to use for de-/serialization.</param>
    public TypeInformationSerializationSchema(TypeInformation<T> typeInfo, TypeSerializer<T> serializer)
        : base(typeInfo)
    {
        ArgumentNullException.ThrowIfNull(serializer);
        _serializer = serializer;
    }

    /// <inheritdoc/>
    public override T Deserialize(byte[] message)
    {
        _input.SetBuffer(message);
        try
        {
            return _serializer.Deserialize(_input);
        }
        catch (IOException e)
        {
            throw new FlinkRuntimeException("Unable to deserialize message", e);
        }
    }

    /// <inheritdoc/>
    [PublicEvolving]
    public virtual void Open(SerializationSchema.IInitializationContext context)
    {
    }

    /// <inheritdoc/>
    public virtual byte[] Serialize(T element)
    {
        // PORT NOTE: Java clears the buffer only if the element has been written without an error. After an
        // error, the next message starts with the bytes of the failed one.
        _output.Clear();
        try
        {
            _serializer.Serialize(element, _output);
        }
        catch (IOException e)
        {
            throw new FlinkRuntimeException("Unable to serialize record", e);
        }
        return _output.GetCopyOfBuffer();
    }
}
