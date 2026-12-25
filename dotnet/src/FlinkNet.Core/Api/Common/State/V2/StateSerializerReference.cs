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
using FlinkNet.Api.Common.Functions;
using FlinkNet.Api.Common.Serialization;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Api.Common.State.V2;

/// <summary>
/// A reference to a serializer. This also provides functions for lazy initialization.
///
/// <para>PORT NOTE: Java only has this class for the second generation of state, and repeats its code in
/// the <c>StateDescriptor</c> of the first one.</para>
/// </summary>
/// <typeparam name="T">the type for serialization.</typeparam>
[Internal]
internal sealed class StateSerializerReference<T>
{
    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(StateSerializerReference<T>));

    private TypeSerializer<T>? _serializer;

    public StateSerializerReference(TypeInformation<T> typeInfo)
    {
        ArgumentNullException.ThrowIfNull(typeInfo);
        TypeInformation = typeInfo;
    }

    public StateSerializerReference(TypeSerializer<T> serializer)
    {
        ArgumentNullException.ThrowIfNull(serializer);
        _serializer = serializer;
    }

    /// <summary>
    /// The type information describing the value type. Only used if the serializer is created lazily,
    /// else null.
    /// </summary>
    public TypeInformation<T>? TypeInformation { get; }

    /// <summary>
    /// Whether the serializer has been initialized. Serializer initialization is lazy, to allow
    /// parametrization of serializers with an <see cref="ExecutionConfig"/> via
    /// <see cref="InitializeUnlessSet(ExecutionConfig)"/>.
    /// </summary>
    public bool IsInitialized => Volatile.Read(ref _serializer) != null;

    /// <exception cref="InvalidOperationException">If the serializer has not been
    /// initialized.</exception>
    public TypeSerializer<T> Serializer =>
        Volatile.Read(ref _serializer)
            ?? throw new InvalidOperationException("Serializer not yet initialized.");

    /// <summary>
    /// Initializes the serializer, unless it has been initialized before.
    ///
    /// <para>PORT NOTE: Java also takes null, and passes it on to the type information. Most basic types
    /// do not need a config, but POJOs do.</para>
    /// </summary>
    /// <param name="executionConfig">The execution config to use when creating the serializer.</param>
    public void InitializeUnlessSet(ExecutionConfig executionConfig)
    {
        ArgumentNullException.ThrowIfNull(executionConfig);
        InitializeUnlessSet(new ConfigSerializerFactory(executionConfig.SerializerConfig));
    }

    public void InitializeUnlessSet(ISerializerFactory serializerFactory)
    {
        ArgumentNullException.ThrowIfNull(serializerFactory);
        if (!IsInitialized)
        {
            TypeSerializer<T> serializer = serializerFactory.CreateSerializer(TypeInformation!);
            // if several threads get here, all of them use the serializer of the first one
            if (Interlocked.CompareExchange(ref _serializer, serializer, null) != null)
            {
                Log.LogDebug("Someone else beat us at initializing the serializer.");
            }
        }
    }

    public override string ToString() => Volatile.Read(ref _serializer)?.ToString() ?? "null";

    private sealed class ConfigSerializerFactory(ISerializerConfig config) : ISerializerFactory
    {
        public TypeSerializer<TValue> CreateSerializer<TValue>(TypeInformation<TValue> typeInformation) =>
            typeInformation.CreateSerializer(config);
    }
}
