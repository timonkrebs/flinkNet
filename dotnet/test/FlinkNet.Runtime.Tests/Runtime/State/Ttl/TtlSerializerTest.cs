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
using FlinkNet.Runtime.State.Ttl;
using FlinkNet.Tests.Api.Common.TypeUtils;
using FlinkNet.Tests.Runtime.State.Heap;
using FlinkNet.Tests.TestUtils.StateMigration;
using Xunit;

namespace FlinkNet.Tests.Runtime.State.Ttl;

/// <summary>Tests for <see cref="TtlSerializer{T}"/>. In Java, there is only a test that reads what earlier
/// versions of Flink have written.</summary>
public class TtlSerializerTest : SerializerTestBase<TtlValue<string>>
{
    protected override TypeSerializer<TtlValue<string>> CreateSerializer() =>
        new TtlSerializer<string>(LongSerializer.Instance, StringSerializer.Instance);

    protected override int ExpectedLength => -1;

    protected override TtlValue<string>[] GetTestData() =>
        [new("a", 0), new("", -1), new("hello TTL", long.MaxValue), new("ü", long.MinValue)];

    // a null value depends on the serializer of the value
    [Fact]
    public override void TestNullability()
    {
        var output = new DataOutputSerializer(16);
        CreateSerializer().Serialize(new TtlValue<string>(null!, 5), output);
        Assert.Equal(
            new TtlValue<string>(null!, 5),
            CreateSerializer().Deserialize(new DataInputDeserializer(output.GetCopyOfBuffer())));
    }

    /// <summary>The timestamp comes first.</summary>
    [Fact]
    public void TestFormat()
    {
        var output = new DataOutputSerializer(16);
        new TtlSerializer<int>(LongSerializer.Instance, IntSerializer.Instance)
            .Serialize(new TtlValue<int>(7, 258), output);
        Assert.Equal([0, 0, 0, 0, 0, 0, 1, 2, 0, 0, 0, 7], output.GetCopyOfBuffer());
    }

    [Fact]
    public void TestFixedLength() =>
        Assert.Equal(12, new TtlSerializer<int>(LongSerializer.Instance, IntSerializer.Instance).Length);

    /// <summary>The serializer is only duplicated if the one of the value needs that.</summary>
    [Fact]
    public void TestDuplicateOnlyIfNeeded()
    {
        TypeSerializer<TtlValue<string>> serializer = CreateSerializer();
        Assert.Same(serializer, serializer.Duplicate());

        var valueSerializer = new TestDuplicateSerializer();
        var statefulSerializer = new TtlSerializer<int>(LongSerializer.Instance, valueSerializer);
        var duplicate = (TtlSerializer<int>)statefulSerializer.Duplicate();
        Assert.NotSame(statefulSerializer, duplicate);
        Assert.NotSame(valueSerializer, duplicate.ValueSerializer);
    }

    /// <summary>A changed serializer of the value has the same consequences as without a time to
    /// live.</summary>
    [Fact]
    public void TestCompatibility()
    {
        TypeSerializerSchemaCompatibility<TtlValue<TestType>> Resolve(
            TypeSerializer<TestType> newSerializer) =>
            new TtlSerializer<TestType>(LongSerializer.Instance, newSerializer)
                .SnapshotConfiguration()
                .ResolveSchemaCompatibility(
                    new TtlSerializer<TestType>(LongSerializer.Instance, new TestType.V1TestTypeSerializer())
                        .SnapshotConfiguration());

        Assert.True(Resolve(new TestType.V1TestTypeSerializer()).IsCompatibleAsIs());
        Assert.True(Resolve(new TestType.V2TestTypeSerializer()).IsCompatibleAfterMigration());
        Assert.True(Resolve(new TestType.IncompatibleTestTypeSerializer()).IsIncompatible());

        TypeSerializerSchemaCompatibility<TtlValue<TestType>> reconfigured =
            Resolve(new TestType.ReconfigurationRequiringTestTypeSerializer());
        Assert.True(reconfigured.IsCompatibleWithReconfiguredSerializer());
        Assert.IsType<TestType.V1TestTypeSerializer>(
            ((TtlSerializer<TestType>)reconfigured.GetReconfiguredSerializer()).ValueSerializer);
    }
}
