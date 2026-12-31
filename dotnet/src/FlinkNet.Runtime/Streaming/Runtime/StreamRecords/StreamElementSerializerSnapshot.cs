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
using FlinkNet.Api.Common.TypeUtils;

namespace FlinkNet.Streaming.Runtime.StreamRecords;

/// <summary>Configuration snapshot specific to the <see cref="StreamElementSerializer{T}"/>.</summary>
[Internal]
public sealed class StreamElementSerializerSnapshot<T>
    : CompositeTypeSerializerSnapshot<StreamElement, StreamElementSerializer<T>>
{
    private const int Version = 2;

    /// <summary>Constructor for read instantiation.</summary>
    public StreamElementSerializerSnapshot()
    {
    }

    internal StreamElementSerializerSnapshot(StreamElementSerializer<T> serializerInstance)
        : base(serializerInstance)
    {
    }

    protected override int CurrentOuterSnapshotVersion => Version;

    protected override TypeSerializer[] GetNestedSerializers(StreamElementSerializer<T> outerSerializer) =>
        [outerSerializer.ContainedTypeSerializer];

    protected override StreamElementSerializer<T> CreateOuterSerializerWithNestedSerializers(
        TypeSerializer[] nestedSerializers) => new((TypeSerializer<T>)nestedSerializers[0]);
}
