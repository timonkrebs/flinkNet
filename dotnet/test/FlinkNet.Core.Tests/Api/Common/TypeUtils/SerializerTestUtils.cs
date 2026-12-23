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
using FlinkNet.Core.Memory;
using Xunit;

namespace FlinkNet.Tests.Api.Common.TypeUtils;

/// <summary>Writes and reads records and snapshots.</summary>
internal static class SerializerTestUtils
{
    public static byte[] Write<T>(TypeSerializer<T> serializer, T record)
    {
        var output = new DataOutputSerializer(64);
        serializer.Serialize(record, output);
        return output.GetCopyOfBuffer();
    }

    /// <summary>Reads a record, and checks that nothing is left.</summary>
    public static T Read<T>(TypeSerializer<T> serializer, byte[] data)
    {
        var input = new DataInputDeserializer(data);
        T record = serializer.Deserialize(input);
        Assert.Equal(0, input.Available);
        return record;
    }

    /// <inheritdoc cref="Read{T}(TypeSerializer{T}, byte[])"/>
    public static T Read<T>(TypeSerializer<T> serializer, byte[] data, T reuse)
    {
        var input = new DataInputDeserializer(data);
        T record = serializer.Deserialize(reuse, input);
        Assert.Equal(0, input.Available);
        return record;
    }

    /// <summary>Copies a record in its serialized form, and checks that nothing is left.</summary>
    public static byte[] Copy<T>(TypeSerializer<T> serializer, byte[] data)
    {
        var input = new DataInputDeserializer(data);
        var output = new DataOutputSerializer(64);
        serializer.Copy(input, output);
        Assert.Equal(0, input.Available);
        return output.GetCopyOfBuffer();
    }

    public static byte[] WriteSnapshot(TypeSerializerSnapshot snapshot)
    {
        var output = new DataOutputSerializer(64);
        TypeSerializerSnapshotSerializationUtil.WriteSerializerSnapshot(output, snapshot);
        return output.GetCopyOfBuffer();
    }

    /// <summary>Reads a snapshot, and checks that nothing is left.</summary>
    public static TypeSerializerSnapshot ReadSnapshot(byte[] data)
    {
        var input = new DataInputDeserializer(data);
        TypeSerializerSnapshot snapshot =
            TypeSerializerSnapshotSerializationUtil.ReadSerializerSnapshot(input);
        Assert.Equal(0, input.Available);
        return snapshot;
    }

    /// <summary>Writes the snapshot of a serializer and reads it again.</summary>
    public static TypeSerializerSnapshot<T> WriteAndReadSnapshot<T>(TypeSerializer<T> serializer) =>
        (TypeSerializerSnapshot<T>)ReadSnapshot(WriteSnapshot(serializer.SnapshotConfiguration()));
}
