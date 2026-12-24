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

/// <summary>Test suite for the <see cref="CompositeTypeSerializerSnapshot{T, TSerializer}"/>.</summary>
public class CompositeTypeSerializerSnapshotTest
{
    // ------------------------------------------------------------------------------------------
    //  Scope: tests CompositeTypeSerializerSnapshot.ResolveSchemaCompatibility
    // ------------------------------------------------------------------------------------------

    [Fact]
    public void TestIncompatiblePrecedence()
    {
        TypeSerializer[] testNestedSerializers =
        [
            new NestedSerializer(TargetCompatibility.CompatibleAsIs),
            new NestedSerializer(TargetCompatibility.CompatibleAfterMigration),
            new NestedSerializer(TargetCompatibility.Incompatible),
            new NestedSerializer(TargetCompatibility.CompatibleWithReconfiguredSerializer),
        ];

        TypeSerializerSchemaCompatibility<string> compatibility =
            SnapshotCompositeSerializerAndGetSchemaCompatibilityAfterRestore(
                testNestedSerializers, testNestedSerializers, OuterSchemaCompatibility.CompatibleAsIs);

        Assert.True(compatibility.IsIncompatible());
    }

    [Fact]
    public void TestCompatibleAfterMigrationPrecedence()
    {
        TypeSerializer[] testNestedSerializers =
        [
            new NestedSerializer(TargetCompatibility.CompatibleAsIs),
            new NestedSerializer(TargetCompatibility.CompatibleAfterMigration),
            new NestedSerializer(TargetCompatibility.CompatibleWithReconfiguredSerializer),
            new NestedSerializer(TargetCompatibility.CompatibleAsIs),
        ];

        TypeSerializerSchemaCompatibility<string> compatibility =
            SnapshotCompositeSerializerAndGetSchemaCompatibilityAfterRestore(
                testNestedSerializers, testNestedSerializers, OuterSchemaCompatibility.CompatibleAsIs);

        Assert.True(compatibility.IsCompatibleAfterMigration());
    }

    [Fact]
    public void TestCompatibleWithReconfiguredSerializerPrecedence()
    {
        TypeSerializer[] testNestedSerializers =
        [
            new NestedSerializer(TargetCompatibility.CompatibleAsIs),
            new NestedSerializer(TargetCompatibility.CompatibleWithReconfiguredSerializer),
            new NestedSerializer(TargetCompatibility.CompatibleAsIs),
        ];

        TypeSerializerSchemaCompatibility<string> compatibility =
            SnapshotCompositeSerializerAndGetSchemaCompatibilityAfterRestore(
                testNestedSerializers, testNestedSerializers, OuterSchemaCompatibility.CompatibleAsIs);

        Assert.True(compatibility.IsCompatibleWithReconfiguredSerializer());

        TypeSerializer[] reconfiguredNestedSerializers =
            Assert.IsType<TestCompositeTypeSerializer>(compatibility.GetReconfiguredSerializer())
                .NestedSerializers;
        // nested serializer at index 1 should strictly be a ReconfiguredNestedSerializer
        // nested serializer at index 0 and 2 is RestoredNestedSerializer after checking compatibility
        Assert.IsType<RestoredNestedSerializer>(reconfiguredNestedSerializers[0]);
        Assert.IsType<ReconfiguredNestedSerializer>(reconfiguredNestedSerializers[1]);
        Assert.IsType<RestoredNestedSerializer>(reconfiguredNestedSerializers[2]);
    }

    [Fact]
    public void TestCompatibleAsIsPrecedence()
    {
        TypeSerializer[] testNestedSerializers =
        [
            new NestedSerializer(TargetCompatibility.CompatibleAsIs),
            new NestedSerializer(TargetCompatibility.CompatibleAsIs),
        ];

        TypeSerializerSchemaCompatibility<string> compatibility =
            SnapshotCompositeSerializerAndGetSchemaCompatibilityAfterRestore(
                testNestedSerializers, testNestedSerializers, OuterSchemaCompatibility.CompatibleAsIs);

        Assert.True(compatibility.IsCompatibleAsIs());
    }

    [Fact]
    public void TestOuterSnapshotIncompatiblePrecedence()
    {
        TypeSerializer[] testNestedSerializers = [new NestedSerializer(TargetCompatibility.CompatibleAsIs)];

        TypeSerializerSchemaCompatibility<string> compatibility =
            SnapshotCompositeSerializerAndGetSchemaCompatibilityAfterRestore(
                testNestedSerializers, testNestedSerializers, OuterSchemaCompatibility.Incompatible);

        // even though nested serializers are compatible, incompatibility of the outer
        // snapshot should have higher precedence in the final result
        Assert.True(compatibility.IsIncompatible());
    }

    [Fact]
    public void TestOuterSnapshotRequiresMigrationPrecedence()
    {
        TypeSerializer[] testNestedSerializers =
            [new NestedSerializer(TargetCompatibility.CompatibleWithReconfiguredSerializer)];

        TypeSerializerSchemaCompatibility<string> compatibility =
            SnapshotCompositeSerializerAndGetSchemaCompatibilityAfterRestore(
                testNestedSerializers,
                testNestedSerializers,
                OuterSchemaCompatibility.CompatibleAfterMigration);

        // even though nested serializers can be compatible with reconfiguration, the outer
        // snapshot requiring migration should have higher precedence in the final result
        Assert.True(compatibility.IsCompatibleAfterMigration());
    }

    [Fact]
    public void TestNestedFieldSerializerArityMismatchPrecedence()
    {
        TypeSerializer[] initialNestedSerializers =
            [new NestedSerializer(TargetCompatibility.CompatibleAsIs)];
        TypeSerializer[] newNestedSerializers =
        [
            new NestedSerializer(TargetCompatibility.CompatibleAsIs),
            new NestedSerializer(TargetCompatibility.CompatibleAsIs),
            new NestedSerializer(TargetCompatibility.CompatibleAsIs),
        ];

        TypeSerializerSchemaCompatibility<string> compatibility =
            SnapshotCompositeSerializerAndGetSchemaCompatibilityAfterRestore(
                initialNestedSerializers, newNestedSerializers, OuterSchemaCompatibility.CompatibleAsIs);

        // arity mismatch in the nested serializers should return incompatible as the result
        Assert.True(compatibility.IsIncompatible());
    }

    private static TypeSerializerSchemaCompatibility<string>
        SnapshotCompositeSerializerAndGetSchemaCompatibilityAfterRestore(
            TypeSerializer[] initialNestedSerializers,
            TypeSerializer[] newNestedSerializers,
            OuterSchemaCompatibility mockOuterSchemaCompatibilityResult)
    {
        TypeSerializerSnapshot<string> testSerializerSnapshot =
            WriteAndRead(new TestCompositeTypeSerializer(initialNestedSerializers).SnapshotConfiguration());

        var newTestSerializer =
            new TestCompositeTypeSerializer(newNestedSerializers, mockOuterSchemaCompatibilityResult);
        return newTestSerializer.SnapshotConfiguration().ResolveSchemaCompatibility(testSerializerSnapshot);
    }

    // ------------------------------------------------------------------------------------------
    //  Scope: tests CompositeTypeSerializerSnapshot.RestoreSerializer
    // ------------------------------------------------------------------------------------------

    [Fact]
    public void TestRestoreCompositeTypeSerializer()
    {
        // the target compatibilities of the nested serializers don't matter,
        // because we're only testing the restore serializer
        TypeSerializer[] testNestedSerializers =
        [
            new NestedSerializer(TargetCompatibility.CompatibleAsIs),
            new NestedSerializer(TargetCompatibility.Incompatible),
            new NestedSerializer(TargetCompatibility.CompatibleAfterMigration),
        ];

        TypeSerializerSnapshot<string> testSerializerSnapshot =
            WriteAndRead(new TestCompositeTypeSerializer(testNestedSerializers).SnapshotConfiguration());

        // now, restore the composite type serializer;
        // the restored nested serializers should be RestoredNestedSerializers
        var testSerializer =
            Assert.IsType<TestCompositeTypeSerializer>(testSerializerSnapshot.RestoreSerializer());
        Assert.Equal(3, testSerializer.NestedSerializers.Length);
        Assert.All(
            testSerializer.NestedSerializers, nested => Assert.IsType<RestoredNestedSerializer>(nested));
        Assert.Equal(testNestedSerializers, testSerializer.NestedSerializers);
    }

    // ------------------------------------------------------------------------------------------
    //  Test utilities
    // ------------------------------------------------------------------------------------------

    private static TypeSerializerSnapshot<string> WriteAndRead(TypeSerializerSnapshot<string> snapshot)
    {
        var output = new DataOutputSerializer(128);
        TypeSerializerSnapshot.WriteVersionedSnapshot(output, snapshot);

        var input = new DataInputDeserializer(output.GetCopyOfBuffer());
        return Assert.IsAssignableFrom<TypeSerializerSnapshot<string>>(
            TypeSerializerSnapshot.ReadVersionedSnapshot(input));
    }

    /// <summary>Delegates everything except the snapshot to the <see cref="StringSerializer"/>.</summary>
    public abstract class DelegatingSerializer : TypeSerializer<string>
    {
        public override bool IsImmutableType => false;

        public override int Length => 0;

        public override TypeSerializer<string> Duplicate() => this;

        public override string CreateInstance() => StringSerializer.Instance.CreateInstance();

        public override string Copy(string from) => StringSerializer.Instance.Copy(from);

        public override string Copy(string from, string reuse) => StringSerializer.Instance.Copy(from, reuse);

        public override void Serialize(string record, IDataOutputView target) =>
            StringSerializer.Instance.Serialize(record, target);

        public override string Deserialize(IDataInputView source) =>
            StringSerializer.Instance.Deserialize(source);

        public override string Deserialize(string reuse, IDataInputView source) =>
            StringSerializer.Instance.Deserialize(reuse, source);

        public override void Copy(IDataInputView source, IDataOutputView target) =>
            StringSerializer.Instance.Copy(source, target);
    }

    /// <summary>
    /// A simple composite serializer used for testing. It can be configured with an array of nested
    /// serializers, as well as outer configuration (represented as string).
    /// </summary>
    public sealed class TestCompositeTypeSerializer(
        TypeSerializer[] nestedSerializers,
        OuterSchemaCompatibility mockOuterSchemaCompatibility = OuterSchemaCompatibility.CompatibleAsIs)
        : DelegatingSerializer
    {
        public OuterSchemaCompatibility MockOuterSchemaCompatibility => mockOuterSchemaCompatibility;

        public TypeSerializer[] NestedSerializers => nestedSerializers;

        public override TypeSerializerSnapshot<string> SnapshotConfiguration() =>
            new TestCompositeTypeSerializerSnapshot(this);

        public override bool Equals(object? obj) =>
            obj is TestCompositeTypeSerializer other
                && other.NestedSerializers.SequenceEqual(nestedSerializers);

        public override int GetHashCode() => nestedSerializers.Length;
    }

    /// <summary>Snapshot class for the <see cref="TestCompositeTypeSerializer"/>.</summary>
    public sealed class TestCompositeTypeSerializerSnapshot
        : CompositeTypeSerializerSnapshot<string, TestCompositeTypeSerializer>
    {
        private OuterSchemaCompatibility _mockOuterSchemaCompatibility;

        public TestCompositeTypeSerializerSnapshot()
        {
        }

        public TestCompositeTypeSerializerSnapshot(TestCompositeTypeSerializer serializer)
            : base(serializer)
        {
            _mockOuterSchemaCompatibility = serializer.MockOuterSchemaCompatibility;
        }

        protected override int CurrentOuterSnapshotVersion => 1;

        protected override TestCompositeTypeSerializer CreateOuterSerializerWithNestedSerializers(
            TypeSerializer[] nestedSerializers) => new(nestedSerializers, _mockOuterSchemaCompatibility);

        protected override TypeSerializer[] GetNestedSerializers(
            TestCompositeTypeSerializer outerSerializer) => outerSerializer.NestedSerializers;

        protected override void WriteOuterSnapshot(IDataOutputView output) =>
            output.WriteInt((int)_mockOuterSchemaCompatibility);

        protected override void ReadOuterSnapshot(int readOuterSnapshotVersion, IDataInputView input)
        {
            Assert.Equal(CurrentOuterSnapshotVersion, readOuterSnapshotVersion);
            _mockOuterSchemaCompatibility = (OuterSchemaCompatibility)input.ReadInt();
        }

        protected override OuterSchemaCompatibility ResolveOuterSchemaCompatibility(
            TypeSerializerSnapshot<string> oldSerializerSnapshot) => _mockOuterSchemaCompatibility;
    }

    public enum TargetCompatibility
    {
        CompatibleAsIs,
        CompatibleAfterMigration,
        CompatibleWithReconfiguredSerializer,
        Incompatible,
    }

    /// <summary>
    /// Used as nested serializers in the test composite serializer. A nested serializer can be
    /// configured with a <see cref="TargetCompatibility"/>, which indicates what the result of the
    /// schema compatibility check should be when a new instance of it is being checked for
    /// compatibility.
    /// </summary>
    public class NestedSerializer(TargetCompatibility targetCompatibility) : DelegatingSerializer
    {
        private readonly TargetCompatibility _targetCompatibility = targetCompatibility;

        public override TypeSerializerSnapshot<string> SnapshotConfiguration() =>
            new NestedSerializerSnapshot(_targetCompatibility);

        public override bool Equals(object? obj) =>
            obj is NestedSerializer other && other._targetCompatibility == _targetCompatibility;

        public override int GetHashCode() => (int)_targetCompatibility;
    }

    /// <summary>Snapshot of the <see cref="NestedSerializer"/>.</summary>
    public sealed class NestedSerializerSnapshot(TargetCompatibility targetCompatibility)
        : TypeSerializerSnapshot<string>
    {
        private TargetCompatibility _targetCompatibility = targetCompatibility;

        public NestedSerializerSnapshot()
            : this(default)
        {
        }

        public override int CurrentVersion => 1;

        public override void WriteSnapshot(IDataOutputView output) =>
            output.WriteInt((int)_targetCompatibility);

        public override void ReadSnapshot(int readVersion, IDataInputView input) =>
            _targetCompatibility = (TargetCompatibility)input.ReadInt();

        public override TypeSerializerSchemaCompatibility<string> ResolveSchemaCompatibility(
            TypeSerializerSnapshot<string> oldSerializerSnapshot)
        {
            Assert.IsType<NestedSerializerSnapshot>(oldSerializerSnapshot);
            return _targetCompatibility switch
            {
                TargetCompatibility.CompatibleAsIs =>
                    TypeSerializerSchemaCompatibility<string>.CompatibleAsIs(),
                TargetCompatibility.CompatibleAfterMigration =>
                    TypeSerializerSchemaCompatibility<string>.CompatibleAfterMigration(),
                TargetCompatibility.CompatibleWithReconfiguredSerializer =>
                    TypeSerializerSchemaCompatibility<string>.CompatibleWithReconfiguredSerializer(
                        new ReconfiguredNestedSerializer(_targetCompatibility)),
                TargetCompatibility.Incompatible => TypeSerializerSchemaCompatibility<string>.Incompatible(),
                _ => throw new InvalidOperationException("Unexpected target compatibility."),
            };
        }

        public override TypeSerializer<string> RestoreSerializer() =>
            new RestoredNestedSerializer(_targetCompatibility);
    }

    /// <summary>
    /// A variant of the <see cref="NestedSerializer"/> used only when creating a reconfigured
    /// instance of the serializer. This is used in tests as a tag to identify that the correct
    /// serializer instances are being used.
    /// </summary>
    private sealed class ReconfiguredNestedSerializer(TargetCompatibility targetCompatibility)
        : NestedSerializer(targetCompatibility);

    /// <summary>
    /// A variant of the <see cref="NestedSerializer"/> used only when creating a restored instance
    /// of the serializer. This is used in tests as a tag to identify that the correct serializer
    /// instances are being used.
    /// </summary>
    private sealed class RestoredNestedSerializer(TargetCompatibility targetCompatibility)
        : NestedSerializer(targetCompatibility);
}
