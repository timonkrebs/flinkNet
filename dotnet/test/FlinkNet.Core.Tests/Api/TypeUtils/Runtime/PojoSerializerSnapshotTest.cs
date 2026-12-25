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
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Api.TypeUtils;
using FlinkNet.Api.TypeUtils.Runtime;
using FlinkNet.Core.Memory;
using FlinkNet.Tests.TestUtils.Logging;
using FlinkNet.Tests.TestUtils.Migration;
using FlinkNet.Util;
using Microsoft.Extensions.Logging;
using Xunit;
using static FlinkNet.Tests.Api.Common.TypeUtils.SerializerTestUtils;

namespace FlinkNet.Tests.Api.TypeUtils.Runtime;

/// <summary>Tests for the <see cref="PojoSerializerSnapshot{T}"/>.</summary>
public class PojoSerializerSnapshotTest
{
    private static readonly TestPojoField IdField = new("Id", IntSerializer.Instance);

    private static readonly TestPojoField NameField = new("Name", StringSerializer.Instance);

    private static readonly TestPojoField HeightField = new("Height", DoubleSerializer.Instance);

    // --------------------------------------------------------------------------------------------
    //  Tests for PojoSerializerSnapshot.RestoreSerializer
    // --------------------------------------------------------------------------------------------

    [Fact]
    public void TestRestoreSerializerWithSameFields() =>
        AssertRestored([IdField, NameField, HeightField]);

    [Fact]
    public void TestRestoreSerializerWithRemovedFields() =>
        AssertRestored([IdField.Removed(), NameField, HeightField.Removed()]);

    [Fact]
    public void TestRestoreSerializerWithNewFields() => AssertRestored([HeightField]);

    private static void AssertRestored(TestPojoField[] fields)
    {
        var restored = Assert.IsType<PojoSerializer<TestPojo>>(
            CreateSerializer(fields).SnapshotConfiguration().RestoreSerializer());

        Assert.Equal(
            fields.Select(field => (field.Name, field.Serializer)),
            restored.Fields.Select(field => (field.Field?.Name, field.Serializer)));
    }

    // --------------------------------------------------------------------------------------------
    //  Tests for PojoSerializerSnapshot.ResolveSchemaCompatibility
    // --------------------------------------------------------------------------------------------

    [Fact]
    public void TestResolveSchemaCompatibilityWithSameFields() =>
        Assert.True(
            Resolve([IdField, NameField, HeightField], [IdField, NameField, HeightField])
                .IsCompatibleAsIs());

    [Fact]
    public void TestResolveSchemaCompatibilityWithRemovedFields() =>
        Assert.True(
            Resolve([IdField.Removed(), NameField, HeightField.Removed()], [NameField])
                .IsCompatibleAfterMigration());

    [Fact]
    public void TestResolveSchemaCompatibilityWithNewFields() =>
        Assert.True(
            Resolve([HeightField], [IdField, NameField, HeightField]).IsCompatibleAfterMigration());

    [Fact]
    public void TestResolveSchemaCompatibilityWithNewAndRemovedFields() =>
        Assert.True(
            Resolve([IdField.Removed()], [NameField, HeightField]).IsCompatibleAfterMigration());

    [Fact]
    public void TestResolveSchemaCompatibilityWithIncompatibleFieldSerializers()
    {
        TypeSerializerSchemaCompatibility<TestPojo> result = Resolve(
            [IdField, NameField.With<string>(), HeightField],
            [
                IdField,
                NameField.With(TypeSerializerSchemaCompatibility<string>.Incompatible()),
                HeightField,
            ]);
        Assert.True(result.IsIncompatible());
    }

    [Fact]
    public void TestResolveSchemaCompatibilityWithCompatibleAfterMigrationFieldSerializers()
    {
        TypeSerializerSchemaCompatibility<TestPojo> result = Resolve(
            [IdField, NameField, HeightField.With<double>()],
            [
                IdField,
                NameField,
                HeightField.With(TypeSerializerSchemaCompatibility<double>.CompatibleAfterMigration()),
            ]);
        Assert.True(result.IsCompatibleAfterMigration());
    }

    /// <summary>The reconfigured serializer keeps the order that the fields have in the serialized
    /// data.</summary>
    [Fact]
    public void TestResolveSchemaCompatibilityWithCompatibleWithReconfigurationFieldSerializers()
    {
        var reconfigured = new SchemaCompatibilityTestingSerializer<int>();
        TypeSerializerSchemaCompatibility<TestPojo> result = Resolve(
            [HeightField, IdField.With<int>(), NameField],
            [
                IdField.With(
                    TypeSerializerSchemaCompatibility<int>.CompatibleWithReconfiguredSerializer(
                        reconfigured)),
                NameField,
                HeightField,
            ]);

        Assert.True(result.IsCompatibleWithReconfiguredSerializer());
        var serializer = Assert.IsType<PojoSerializer<TestPojo>>(result.GetReconfiguredSerializer());
        Assert.Equal(
            ["Height", "Id", "Name"], serializer.Fields.Select(field => field.Field!.Name));
        Assert.Equal<TypeSerializer>(
            [DoubleSerializer.Instance, reconfigured, StringSerializer.Instance],
            serializer.Fields.Select(field => field.Serializer));
        Assert.Same(reconfigured, serializer.Fields[1].Serializer);
    }

    /// <summary><see cref="PojoTypeInfo{T}"/> sorts the fields, but a serializer can also be created with
    /// another order.</summary>
    [Fact]
    public void TestResolveSchemaCompatibilityWithDifferentFieldOrder()
    {
        TestPojoField[] oldFields = [NameField, IdField, HeightField];
        byte[] data = Write(CreateSerializer(oldFields), new TestPojo { Id = 1, Name = "a", Height = 2 });

        TypeSerializerSchemaCompatibility<TestPojo> result =
            Resolve(oldFields, [HeightField, IdField, NameField]);

        Assert.True(result.IsCompatibleWithReconfiguredSerializer());
        TestPojo pojo = Read(result.GetReconfiguredSerializer(), data);
        Assert.Equal((1, "a", 2), (pojo.Id, pojo.Name, pojo.Height));
    }

    /// <summary>The snapshot of another serializer for the same type.</summary>
    [Fact]
    public void TestResolveSchemaCompatibilityWithOtherSnapshot() =>
        Assert.True(
            CreateSerializer([IdField])
                .SnapshotConfiguration()
                .ResolveSchemaCompatibility(
                    new SchemaCompatibilityTestingSerializer<TestPojo>().SnapshotConfiguration())
                .IsIncompatible());

    // --------------------------------------------------------------------------------------------
    //  Tests for the serialized snapshot
    // --------------------------------------------------------------------------------------------

    /// <summary>The format has the same structure as in Java.</summary>
    [Fact]
    public void TestSerializedFormat()
    {
        const string pojoName =
            "FlinkNet.Tests.Api.TypeUtils.Runtime.PojoSerializerSnapshotTest+TestPojo, FlinkNet.Core.Tests";
        const string subclassName =
            "FlinkNet.Tests.Api.TypeUtils.Runtime.PojoSerializerSnapshotTest+TestSubclass,"
                + " FlinkNet.Core.Tests";
        var config = new SerializerConfigImpl();
        config.RegisterPojoType(typeof(TestSubclass));
        TypeSerializerSnapshot<TestPojo> snapshot =
            CreateSerializer([IdField, NameField.Removed()], config).SnapshotConfiguration();

        Assert.Equal(2, snapshot.CurrentVersion);
        var output = new DataOutputSerializer(64);
        snapshot.WriteSnapshot(output);

        var expected = new DataOutputSerializer(64);
        expected.WriteUTF(pojoName);
        // the fields
        expected.WriteLong(0x4f2c69a3d70L);
        expected.WriteInt(2);
        expected.WriteUTF("Id");
        WriteItem(field =>
        {
            field.WriteUTF(pojoName);
            field.WriteUTF("Id");
        });
        WriteItem(value => TypeSerializerSnapshot.WriteVersionedSnapshot(
            value, IntSerializer.Instance.SnapshotConfiguration()));
        expected.WriteUTF("missing-field-at-1");
        expected.WriteBoolean(false);
        WriteItem(value => TypeSerializerSnapshot.WriteVersionedSnapshot(
            value, StringSerializer.Instance.SnapshotConfiguration()));
        // the registered subclass
        expected.WriteLong(0x4f2c69a3d70L);
        expected.WriteInt(1);
        expected.WriteUTF(subclassName);
        WriteItem(_ => { });
        WriteItem(value => TypeSerializerSnapshot.WriteVersionedSnapshot(
            value,
            TypeInformation.Of<TestSubclass>().CreateSerializer(config).SnapshotConfiguration()));
        // the subclasses that are not registered
        expected.WriteLong(0x4f2c69a3d70L);
        expected.WriteInt(0);
        Assert.Equal(expected.GetCopyOfBuffer(), output.GetCopyOfBuffer());

        // an item starts with its length, so that a reader can skip it
        void WriteItem(Action<DataOutputSerializer> write)
        {
            var item = new DataOutputSerializer(64);
            write(item);
            expected.WriteBoolean(true);
            expected.WriteInt(item.Length);
            expected.Write(item.GetCopyOfBuffer());
        }
    }

    [Fact]
    public void TestReadSnapshotWithOtherVersionOrClass()
    {
        TypeSerializerSnapshot<TestPojo> snapshot = CreateSerializer([IdField]).SnapshotConfiguration();

        Assert.Equal(
            "unrecognized read version 1",
            Assert.Throws<ArgumentException>(() => snapshot.ReadSnapshot(1, new DataInputDeserializer([])))
                .Message);

        var output = new DataOutputSerializer(64);
        InstantiationUtil.WriteTypeName(output, typeof(TestSubclass));
        Assert.Throws<IOException>(
            () => snapshot.ReadSnapshot(2, new DataInputDeserializer(output.GetCopyOfBuffer())));
    }

    /// <summary>A subclass that does not exist any more only matters when it is needed. PORT NOTE: the
    /// exception of Java does not tell the reason.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestSubclassThatCannotBeRead(bool isRegistered)
    {
        var config = new SerializerConfigImpl();
        if (isRegistered)
        {
            config.RegisterPojoType(typeof(TestSubclass));
        }
        PojoSerializer<TestPojo> serializer = CreateSerializer([IdField], config);
        serializer.GetSubclassSerializer(typeof(TestSubclass));
        using var logged = new LoggerAuditing(typeof(PojoSerializerSnapshot<TestPojo>), LogLevel.Trace);
        TypeSerializerSnapshot<TestPojo> snapshot = ReadWithout("TestSubclass", serializer);

        foreach (TypeSerializerSnapshot oldSnapshot in new[]
        {
            snapshot, ReadSnapshot(WriteSnapshot(snapshot)),
        })
        {
            Assert.True(
                CreateSerializer([IdField])
                    .SnapshotConfiguration()
                    .ResolveSchemaCompatibilityUntyped(oldSnapshot)
                    .IsIncompatible());
        }
        var exception = Assert.Throws<InvalidOperationException>(snapshot.RestoreSerializer);
        Assert.StartsWith(
            $"The snapshot of the serializer for {typeof(TestPojo)} contains '", exception.Message);
        Assert.EndsWith("TestSubclasX, FlinkNet.Core.Tests', which could not be read.", exception.Message);
        Assert.StartsWith("Could not find class '", exception.InnerException!.Message);
        LogEvent logEvent = Assert.Single(
            logged.Events, logEvent => ReferenceEquals(logEvent.Exception, exception.InnerException));
        Assert.Equal(LogLevel.Warning, logEvent.Level);
        Assert.StartsWith("Exception while reading ", logEvent.Message);
        Assert.EndsWith("TestSubclasX, FlinkNet.Core.Tests", logEvent.Message);
    }

    /// <summary>The class of the snapshot of a field's serializer does not exist any more.</summary>
    [Fact]
    public void TestFieldSerializerThatCannotBeRead()
    {
        TypeSerializerSnapshot<TestPojo> snapshot =
            ReadWithout("IntSerializerSnapshot", CreateSerializer([IdField]));

        var exception = Assert.Throws<InvalidOperationException>(snapshot.RestoreSerializer);
        Assert.Equal(
            $"The snapshot of the serializer for {typeof(TestPojo)} contains 'Id', which could not be read.",
            exception.Message);
        Assert.NotNull(exception.InnerException);
    }

    /// <summary>Reads the snapshot of a serializer after the last letter of a class name has
    /// changed.</summary>
    private static TypeSerializerSnapshot<TestPojo> ReadWithout(
        string className, PojoSerializer<TestPojo> serializer)
    {
        byte[] data = WriteSnapshot(serializer.SnapshotConfiguration());
        Assert.True(
            BinaryReplacement.Replace(data, className + ",", className[..^1] + "X,") > 0,
            $"The snapshot does not contain {className}.");
        return (TypeSerializerSnapshot<TestPojo>)ReadSnapshot(data);
    }

    // --------------------------------------------------------------------------------------------
    //  Test utilities
    // --------------------------------------------------------------------------------------------

    private static PojoSerializer<TestPojo> CreateSerializer(
        TestPojoField[] fields, ISerializerConfig? config = null) =>
        new(
            Array.ConvertAll(fields, field => field.Serializer),
            Array.ConvertAll(
                fields, field => field.Name is null ? null! : typeof(TestPojo).GetField(field.Name)!),
            config ?? new SerializerConfigImpl());

    private static TypeSerializerSchemaCompatibility<TestPojo> Resolve(
        TestPojoField[] oldFields, TestPojoField[] newFields) =>
        CreateSerializer(newFields)
            .SnapshotConfiguration()
            .ResolveSchemaCompatibility(CreateSerializer(oldFields).SnapshotConfiguration());

    /// <summary>A field of a serializer.</summary>
    /// <param name="Name">The name, or null if the POJO no longer has the field.</param>
    /// <param name="Serializer">The serializer of the field.</param>
    private sealed record TestPojoField(string? Name, TypeSerializer Serializer)
    {
        public TestPojoField Removed() => this with { Name = null };

        /// <summary>Replaces the serializer with one that reports the given compatibility with the last
        /// serializer.</summary>
        public TestPojoField With<T>(TypeSerializerSchemaCompatibility<T>? compatibility = null) =>
            this with { Serializer = new SchemaCompatibilityTestingSerializer<T>(compatibility) };
    }

    public class TestPojo
    {
        public int Id;
        public string? Name;
        public double Height;
    }

    public class TestSubclass : TestPojo;
}
