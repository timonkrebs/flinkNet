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
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Core.Memory;
using Xunit;

namespace FlinkNet.Tests.Api.Common.TypeUtils;

/// <summary>Tests for the <see cref="GenericArraySerializer{C}"/> and its snapshot.</summary>
public class GenericArraySerializerTest
{
    [Fact]
    public void TestSerializationRoundTripWithNulls()
    {
        var serializer = new GenericArraySerializer<string>(StringSerializer.Instance);
        string?[] data = ["beep", null, "boop"];

        var output = new DataOutputSerializer(64);
        serializer.Serialize(data, output);
        string?[] deserialized =
            serializer.Deserialize(new DataInputDeserializer(output.GetCopyOfBuffer()));

        Assert.Equal(data, deserialized);
    }

    [Fact]
    public void TestBinaryCopy()
    {
        var serializer = new GenericArraySerializer<string>(StringSerializer.Instance);
        string?[] data = [null, "x", null];

        var output = new DataOutputSerializer(64);
        serializer.Serialize(data, output);

        var copyTarget = new DataOutputSerializer(64);
        serializer.Copy(new DataInputDeserializer(output.GetCopyOfBuffer()), copyTarget);

        string?[] copied =
            serializer.Deserialize(new DataInputDeserializer(copyTarget.GetCopyOfBuffer()));
        Assert.Equal(data, copied);
    }

    [Fact]
    public void TestObjectCopyAndCreateInstance()
    {
        var serializer = new GenericArraySerializer<string>(StringSerializer.Instance);

        string?[] copy = serializer.Copy(["a", null]);
        Assert.Equal(new string?[] { "a", null }, copy);

        Assert.Empty(serializer.CreateInstance());
        Assert.Same(serializer.CreateInstance(), serializer.CreateInstance());
    }

    [Fact]
    public void TestNull()
    {
        var serializer = new GenericArraySerializer<string>(StringSerializer.Instance);

        Assert.Throws<ArgumentNullException>(
            () => serializer.Serialize(null!, new DataOutputSerializer(8)));
        Assert.Throws<ArgumentNullException>(() => serializer.Copy(null!));
        Assert.Throws<ArgumentNullException>(() => serializer.Copy(null!, []));
    }

    [Fact]
    public void TestSnapshotRoundTripAndCompatibility()
    {
        var serializer = new GenericArraySerializer<string>(StringSerializer.Instance);
        TypeSerializerSnapshot<string?[]> snapshot = serializer.SnapshotConfiguration();

        var output = new DataOutputSerializer(256);
        TypeSerializerSnapshot.WriteVersionedSnapshot(output, snapshot);
        TypeSerializerSnapshot restored = TypeSerializerSnapshot.ReadVersionedSnapshot(
            new DataInputDeserializer(output.GetCopyOfBuffer()));

        var typed = Assert.IsType<GenericArraySerializerSnapshot<string>>(restored);
        Assert.Equal(serializer, typed.RestoreSerializer());

        // same component class and serializer: compatible as is (the outer snapshot check)
        Assert.True(
            serializer
                .SnapshotConfiguration()
                .ResolveSchemaCompatibility(typed)
                .IsCompatibleAsIs());
    }

    /// <summary>A persisted component class that does not match the snapshot's component type
    /// is corrupt data and must be rejected on read, as for tuple snapshots.</summary>
    [Fact]
    public void TestSnapshotRejectsMismatchedComponentClass()
    {
        var output = new DataOutputSerializer(256);
        output.WriteInt(911108); // composite snapshot magic number
        output.WriteInt(1); // outer snapshot version
        FlinkNet.Util.InstantiationUtil.WriteTypeName(output, typeof(int)); // wrong component
        new NestedSerializersSnapshotDelegate(StringSerializer.Instance)
            .WriteNestedSerializerSnapshots(output);

        var snapshot = new GenericArraySerializerSnapshot<string>();
        Assert.Throws<IOException>(
            () => snapshot.ReadSnapshot(3, new DataInputDeserializer(output.GetCopyOfBuffer())));
    }

    /// <summary>A null element (valid in a Java Integer[]) cannot be represented by a
    /// non-nullable value-type component and must be rejected, not replaced with 0.</summary>
    [Fact]
    public void TestNullElementInValueTypeArrayIsRejected()
    {
        var output = new DataOutputSerializer(32);
        output.WriteInt(2);
        output.WriteBoolean(true);
        output.WriteInt(5);
        output.WriteBoolean(false); // null element

        var serializer = new GenericArraySerializer<int>(IntSerializer.Instance);
        Assert.Throws<IOException>(
            () => serializer.Deserialize(new DataInputDeserializer(output.GetCopyOfBuffer())));
    }
}
