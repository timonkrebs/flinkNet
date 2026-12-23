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
using FlinkNet.Api.TypeUtils.Runtime;
using FlinkNet.Core.Memory;
using FlinkNet.Types;
using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Api.Common.TypeUtils;

/// <summary>Tests for the <see cref="GenericTypeSerializerSnapshot{T,TSerializer}"/> with the
/// serializers that use it.</summary>
public class GenericTypeSerializerSnapshotTest
{
    [Fact]
    public void TestFormat()
    {
        TypeSerializerSnapshot<IntValue> snapshot = new ValueSerializer<IntValue>().SnapshotConfiguration();
        Assert.Equal(2, snapshot.CurrentVersion);

        var output = new DataOutputSerializer(64);
        snapshot.WriteSnapshot(output);
        var expected = new DataOutputSerializer(64);
        expected.WriteUTF("FlinkNet.Types.IntValue, FlinkNet.Core");
        Assert.Equal(expected.GetCopyOfBuffer(), output.GetCopyOfBuffer());
    }

    [Fact]
    public void TestRestoresTheSerializer()
    {
        Assert.Equal(
            new ValueSerializer<IntValue>(), WriteAndRead(new ValueSerializer<IntValue>()).RestoreSerializer());
        Assert.Equal(
            new CopyableValueSerializer<IntValue>(),
            WriteAndRead(new CopyableValueSerializer<IntValue>()).RestoreSerializer());
    }

    [Fact]
    public void TestCompatibility()
    {
        var valueSerializer = new ValueSerializer<IntValue>();
        var copyableValueSerializer = new CopyableValueSerializer<IntValue>();

        Assert.True(
            valueSerializer.SnapshotConfiguration()
                .ResolveSchemaCompatibility(WriteAndRead(valueSerializer))
                .IsCompatibleAsIs());
        // another serializer may have written another format
        Assert.True(
            valueSerializer.SnapshotConfiguration()
                .ResolveSchemaCompatibility(WriteAndRead(copyableValueSerializer))
                .IsIncompatible());
        Assert.True(
            copyableValueSerializer.SnapshotConfiguration()
                .ResolveSchemaCompatibility(WriteAndRead(valueSerializer))
                .IsIncompatible());
    }

    [Fact]
    public void TestRejectsTheNameOfAnotherType()
    {
        var output = new DataOutputSerializer(64);
        InstantiationUtil.WriteTypeName(output, typeof(LongValue));
        var input = new DataInputDeserializer(output.GetCopyOfBuffer());

        TypeSerializerSnapshot<IntValue> snapshot = new ValueSerializer<IntValue>().SnapshotConfiguration();
        Assert.Throws<IOException>(() => snapshot.ReadSnapshot(2, input));
    }

    private static TypeSerializerSnapshot<T> WriteAndRead<T>(TypeSerializer<T> serializer)
    {
        var output = new DataOutputSerializer(64);
        TypeSerializerSnapshot.WriteVersionedSnapshot(output, serializer.SnapshotConfiguration());
        return (TypeSerializerSnapshot<T>)TypeSerializerSnapshot.ReadVersionedSnapshot(
            new DataInputDeserializer(output.GetCopyOfBuffer()));
    }
}
