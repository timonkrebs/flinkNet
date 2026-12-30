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

using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Core.Io;
using FlinkNet.Core.Memory;

namespace FlinkNet.Runtime.Plugable;

/// <summary>The serialization delegate exposes an arbitrary element as a <see cref="IIOReadableWritable"/>
/// for serialization, with the help of a type serializer.</summary>
/// <typeparam name="T">The type to be represented as an IIOReadableWritable.</typeparam>
public class SerializationDelegate<T>(TypeSerializer<T> serializer) : IIOReadableWritable
{
    public T Instance { get; set; } = default!;

    public void Write(IDataOutputView output) => serializer.Serialize(Instance, output);

    public void Read(IDataInputView input) =>
        throw new InvalidOperationException("Deserialization method called on SerializationDelegate.");
}
