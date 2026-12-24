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
using FlinkNet.Api.TypeUtils.Runtime;
using FlinkNet.Core.Memory;
using FlinkNet.Util;
using Xunit;
using static FlinkNet.Tests.Api.Common.TypeUtils.SerializerTestUtils;

namespace FlinkNet.Tests.Api.TypeUtils.Runtime;

/// <summary>Tests for the <see cref="ConvertingSerializer{T, TSerialized}"/>.</summary>
public class ConvertingSerializerTest : Common.TypeUtils.SerializerTestBase<int?>
{
    protected override TypeSerializer<int?> CreateSerializer() =>
        new ConvertingSerializer<int?, int>(IntSerializer.Instance);

    protected override int ExpectedLength => sizeof(int);

    protected override int?[] GetTestData() => [0, 1, -1, int.MaxValue, int.MinValue];

    [Fact]
    public void TestNull()
    {
        TypeSerializer<int?> serializer = CreateSerializer();

        Assert.Throws<ArgumentNullException>(() => Write(serializer, null));
        Assert.Null(serializer.Copy(null));
        Assert.Null(serializer.Copy(null, 1));
        Assert.Equal(0, serializer.CreateInstance());
    }

    [Fact]
    public void TestProperties()
    {
        TypeSerializer<int?> serializer = CreateSerializer();

        Assert.True(serializer.IsImmutableType);
        Assert.Same(serializer, serializer.Duplicate());
        Assert.Equal(serializer, CreateSerializer());
        Assert.Equal(serializer.GetHashCode(), CreateSerializer().GetHashCode());
        Assert.False(serializer.Equals(IntSerializer.Instance));
        Assert.Same(IntSerializer.Instance, serializer.WithoutConversion);
        Assert.Same(IntSerializer.Instance, IntSerializer.Instance.WithoutConversion);
    }

    /// <summary>Only the class name of the snapshot is different from that of the other
    /// serializer.</summary>
    [Fact]
    public void TestSnapshotFormat()
    {
        var serializer = new EnumSerializer<Version1.Color>();
        TypeSerializerSnapshot snapshot = serializer.SnapshotConfiguration();
        TypeSerializerSnapshot convertingSnapshot =
            new ConvertingSerializer<Version1.Color?, Version1.Color>(serializer).SnapshotConfiguration();

        Assert.Equal(WriteWithoutName(snapshot), WriteWithoutName(convertingSnapshot));
        Assert.NotEqual(WriteSnapshot(snapshot), WriteSnapshot(convertingSnapshot));

        static byte[] WriteWithoutName(TypeSerializerSnapshot snapshot)
        {
            var output = new DataOutputSerializer(64);
            TypeSerializerSnapshot.WriteVersionedSnapshot(output, snapshot);
            var input = new DataInputDeserializer(output.GetCopyOfBuffer());
            Assert.Equal(snapshot.GetType(), InstantiationUtil.ResolveTypeByName(input));
            byte[] rest = new byte[input.Available];
            input.ReadFully(rest);
            return rest;
        }
    }

    private static class Version1
    {
        public enum Color { Red, Green, Blue }
    }
}

/// <summary>Migration tests for the <see cref="ConvertingSerializer{T, TSerialized}"/>.</summary>
public class ConvertingSerializerUpgradeTest : Common.TypeUtils.TypeSerializerUpgradeTestBase
{
    [Fact]
    public void TestSameType() =>
        AssertUpgrade(
            CreateSerializer<Version1.Color>(),
            Version1.Color.Green,
            CreateSerializer<Version2.Color>(),
            Compatibility.AsIs,
            expectedData: Version2.Color.Green,
            newData: Version2.Color.Blue);

    [Fact]
    public void TestReconfiguration() =>
        AssertUpgrade(
            CreateSerializer<Version1.ReorderedColor>(),
            Version1.ReorderedColor.Green,
            CreateSerializer<Version2.ReorderedColor>(),
            Compatibility.WithReconfiguredSerializer,
            expectedData: Version2.ReorderedColor.Green,
            newData: Version2.ReorderedColor.Blue);

    [Fact]
    public void TestIncompatibleSerializer()
    {
        TypeSerializerSnapshot<int?> snapshot =
            new ConvertingSerializer<int?, int>(IntSerializer.Instance).SnapshotConfiguration();

        Assert.True(
            snapshot.ResolveSchemaCompatibility(
                new ConvertingSerializer<int?, int>(new OtherSerializer()).SnapshotConfiguration())
                .IsIncompatible());
        Assert.True(
            snapshot.ResolveSchemaCompatibility(new OtherNullableSnapshot()).IsIncompatible());
    }

    private static ConvertingSerializer<T?, T> CreateSerializer<T>()
        where T : struct, Enum => new(new EnumSerializer<T>());

    private static class Version1
    {
        public enum Color { Red, Green, Blue }

        public enum ReorderedColor { Red, Green, Blue }
    }

    private static class Version2
    {
        public enum Color { Red, Green, Blue }

        public enum ReorderedColor { Green, Blue, Red }
    }

    private sealed class OtherSerializer : TypeSerializerSingleton<int>
    {
        public override bool IsImmutableType => true;

        public override int Length => sizeof(int);

        public override int CreateInstance() => 0;

        public override int Copy(int from) => from;

        public override int Copy(int from, int reuse) => from;

        public override void Serialize(int record, IDataOutputView target) => target.WriteInt(record);

        public override int Deserialize(IDataInputView source) => source.ReadInt();

        public override int Deserialize(int reuse, IDataInputView source) => source.ReadInt();

        public override void Copy(IDataInputView source, IDataOutputView target) =>
            target.WriteInt(source.ReadInt());

        public override TypeSerializerSnapshot<int> SnapshotConfiguration() => new OtherSnapshot();
    }

    private sealed class OtherSnapshot() : SimpleTypeSerializerSnapshot<int>(() => new OtherSerializer());

    private sealed class OtherNullableSnapshot() : SimpleTypeSerializerSnapshot<int?>(() => null!);
}
