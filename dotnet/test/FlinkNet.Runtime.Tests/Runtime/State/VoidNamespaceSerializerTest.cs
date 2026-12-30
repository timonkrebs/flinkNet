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

using FlinkNet.Api.Common.Serialization;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Core.Memory;
using FlinkNet.Runtime.State;
using Xunit;

namespace FlinkNet.Tests.Runtime.State;

/// <summary>Tests for <see cref="VoidNamespaceSerializer"/>. In Java, there is only a test that reads what
/// earlier versions of Flink have written.</summary>
public class VoidNamespaceSerializerTest
{
    /// <summary>The serializer writes a byte, although its length is 0. Both are part of the
    /// format.</summary>
    [Fact]
    public void TestSerialize()
    {
        TypeSerializer<VoidNamespace> serializer = new VoidNamespaceTypeInfo().CreateSerializer(
            new SerializerConfigImpl());
        var output = new DataOutputSerializer(4);
        serializer.Serialize(VoidNamespace.Instance, output);
        Assert.Equal([0], output.GetCopyOfBuffer());
        Assert.Equal(0, serializer.Length);

        var input = new DataInputDeserializer([0, 0]);
        Assert.Same(VoidNamespace.Instance, serializer.Deserialize(input));
        serializer.Copy(input, output);
        Assert.Equal([0, 0], output.GetCopyOfBuffer());
        Assert.Equal(0, input.Available);
    }

    [Fact]
    public void TestSingleton()
    {
        VoidNamespaceSerializer serializer = VoidNamespaceSerializer.Instance;
        Assert.Same(serializer, serializer.Duplicate());
        Assert.Same(VoidNamespace.Instance, serializer.CreateInstance());
        Assert.Same(VoidNamespace.Instance, serializer.Copy(VoidNamespace.Instance));
        Assert.True(serializer.IsImmutableType);
    }

    [Fact]
    public void TestSnapshot()
    {
        TypeSerializerSnapshot<VoidNamespace> snapshot =
            VoidNamespaceSerializer.Instance.SnapshotConfiguration();
        var output = new DataOutputSerializer(64);
        TypeSerializerSnapshot.WriteVersionedSnapshot(output, snapshot);
        var restored = (TypeSerializerSnapshot<VoidNamespace>)TypeSerializerSnapshot.ReadVersionedSnapshot(
            new DataInputDeserializer(output.GetCopyOfBuffer()));
        Assert.True(snapshot.ResolveSchemaCompatibility(restored).IsCompatibleAsIs());
        Assert.Same(VoidNamespaceSerializer.Instance, restored.RestoreSerializer());
    }
}
