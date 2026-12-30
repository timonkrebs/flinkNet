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
using FlinkNet.Runtime.State;
using FlinkNet.Tests.TestUtils.StateMigration;
using Xunit;

namespace FlinkNet.Tests.Runtime.State;

/// <summary>Test suit for <see cref="StateSerializerProvider{T}"/>.</summary>
public class StateSerializerProviderTest
{
    private static readonly TestType.V1TestTypeSerializer V1Serializer = new();

    private static StateSerializerProvider<TestType> FromV1Snapshot() =>
        StateSerializerProvider.FromPreviousSerializerSnapshot(V1Serializer.SnapshotConfiguration());

    // --------------------------------------------------------------------------------
    //  Tests for CurrentSchemaSerializer()
    // --------------------------------------------------------------------------------

    [Fact]
    public void TestCurrentSchemaSerializerForEagerlyRegisteredStateSerializerProvider()
    {
        StateSerializerProvider<TestType> testProvider =
            StateSerializerProvider.FromNewRegisteredSerializer(V1Serializer);
        Assert.IsType<TestType.V1TestTypeSerializer>(testProvider.CurrentSchemaSerializer());
    }

    [Fact]
    public void TestCurrentSchemaSerializerForLazilyRegisteredStateSerializerProvider()
    {
        StateSerializerProvider<TestType> testProvider = FromV1Snapshot();
        Assert.IsType<TestType.V1TestTypeSerializer>(testProvider.CurrentSchemaSerializer());
    }

    // --------------------------------------------------------------------------------
    //  Tests for PreviousSchemaSerializer()
    // --------------------------------------------------------------------------------

    [Fact]
    public void TestPreviousSchemaSerializerForEagerlyRegisteredStateSerializerProvider()
    {
        StateSerializerProvider<TestType> testProvider =
            StateSerializerProvider.FromNewRegisteredSerializer(V1Serializer);

        // this should fail with an exception
        Assert.Throws<NotSupportedException>(testProvider.PreviousSchemaSerializer);
    }

    [Fact]
    public void TestPreviousSchemaSerializerForLazilyRegisteredStateSerializerProvider()
    {
        StateSerializerProvider<TestType> testProvider = FromV1Snapshot();
        Assert.IsType<TestType.V1TestTypeSerializer>(testProvider.PreviousSchemaSerializer());
    }

    [Fact]
    public void TestLazyInstantiationOfPreviousSchemaSerializer()
    {
        // create the provider with an exception throwing snapshot;
        // this would throw an exception if the restore serializer was eagerly accessed
        StateSerializerProvider<string> testProvider =
            StateSerializerProvider.FromPreviousSerializerSnapshot(new ExceptionThrowingSerializerSnapshot());

        // if we fail here, that means the restore serializer was indeed lazily accessed
        Assert.Throws<NotSupportedException>(testProvider.PreviousSchemaSerializer);
    }

    // --------------------------------------------------------------------------------
    //  Tests for RegisterNewSerializerForRestoredState(TypeSerializer)
    // --------------------------------------------------------------------------------

    [Fact]
    public void TestRegisterNewSerializerWithEagerlyRegisteredStateSerializerProviderShouldFail()
    {
        StateSerializerProvider<TestType> testProvider =
            StateSerializerProvider.FromNewRegisteredSerializer(V1Serializer);
        Assert.Throws<NotSupportedException>(() =>
            testProvider.RegisterNewSerializerForRestoredState(new TestType.V2TestTypeSerializer()));
    }

    [Fact]
    public void TestRegisterNewSerializerTwiceWithLazilyRegisteredStateSerializerProviderShouldFail()
    {
        StateSerializerProvider<TestType> testProvider = FromV1Snapshot();
        testProvider.RegisterNewSerializerForRestoredState(new TestType.V2TestTypeSerializer());

        // second registration should fail
        Assert.Throws<NotSupportedException>(() =>
            testProvider.RegisterNewSerializerForRestoredState(new TestType.V2TestTypeSerializer()));
    }

    [Fact]
    public void TestLazilyRegisterNewCompatibleAsIsSerializer()
    {
        StateSerializerProvider<TestType> testProvider = FromV1Snapshot();

        // register compatible serializer for state
        TypeSerializerSchemaCompatibility<TestType> schemaCompatibility =
            testProvider.RegisterNewSerializerForRestoredState(new TestType.V1TestTypeSerializer());
        Assert.True(schemaCompatibility.IsCompatibleAsIs());

        Assert.IsType<TestType.V1TestTypeSerializer>(testProvider.CurrentSchemaSerializer());
        Assert.IsType<TestType.V1TestTypeSerializer>(testProvider.PreviousSchemaSerializer());
    }

    [Fact]
    public void TestLazilyRegisterNewCompatibleAfterMigrationSerializer()
    {
        StateSerializerProvider<TestType> testProvider = FromV1Snapshot();

        // register serializer that requires migration for state
        TypeSerializerSchemaCompatibility<TestType> schemaCompatibility =
            testProvider.RegisterNewSerializerForRestoredState(new TestType.V2TestTypeSerializer());
        Assert.True(schemaCompatibility.IsCompatibleAfterMigration());

        Assert.IsType<TestType.V2TestTypeSerializer>(testProvider.CurrentSchemaSerializer());
        Assert.IsType<TestType.V1TestTypeSerializer>(testProvider.PreviousSchemaSerializer());
    }

    [Fact]
    public void TestLazilyRegisterNewSerializerRequiringReconfiguration()
    {
        StateSerializerProvider<TestType> testProvider = FromV1Snapshot();

        // register serializer that requires reconfiguration, and verify that
        // the resulting current schema serializer is the reconfigured one
        TypeSerializerSchemaCompatibility<TestType> schemaCompatibility =
            testProvider.RegisterNewSerializerForRestoredState(
                new TestType.ReconfigurationRequiringTestTypeSerializer());
        Assert.True(schemaCompatibility.IsCompatibleWithReconfiguredSerializer());
        Assert.IsType<TestType.V1TestTypeSerializer>(testProvider.CurrentSchemaSerializer());
    }

    [Fact]
    public void TestLazilyRegisterIncompatibleSerializer()
    {
        StateSerializerProvider<TestType> testProvider = FromV1Snapshot();

        // register serializer that requires migration for state
        TypeSerializerSchemaCompatibility<TestType> schemaCompatibility =
            testProvider.RegisterNewSerializerForRestoredState(new TestType.IncompatibleTestTypeSerializer());
        Assert.True(schemaCompatibility.IsIncompatible());

        // a serializer for the current schema will no longer be accessible
        Assert.Throws<InvalidOperationException>(testProvider.CurrentSchemaSerializer);
    }

    // --------------------------------------------------------------------------------
    //  Tests for SetPreviousSerializerSnapshotForRestoredState(TypeSerializerSnapshot)
    // --------------------------------------------------------------------------------

    [Fact]
    public void TestSetSerializerSnapshotWithLazilyRegisteredSerializerProviderShouldFail()
    {
        StateSerializerProvider<TestType> testProvider = FromV1Snapshot();
        Assert.Throws<NotSupportedException>(() =>
            testProvider.SetPreviousSerializerSnapshotForRestoredState(V1Serializer.SnapshotConfiguration()));
    }

    [Fact]
    public void TestSetSerializerSnapshotTwiceWithEagerlyRegisteredSerializerProviderShouldFail()
    {
        StateSerializerProvider<TestType> testProvider =
            StateSerializerProvider.FromNewRegisteredSerializer(V1Serializer);
        testProvider.SetPreviousSerializerSnapshotForRestoredState(V1Serializer.SnapshotConfiguration());

        // second registration should fail
        Assert.Throws<NotSupportedException>(() =>
            testProvider.SetPreviousSerializerSnapshotForRestoredState(V1Serializer.SnapshotConfiguration()));
    }

    [Fact]
    public void TestEagerlyRegisterNewCompatibleAsIsSerializer()
    {
        StateSerializerProvider<TestType> testProvider =
            StateSerializerProvider.FromNewRegisteredSerializer(V1Serializer);

        // set previous serializer snapshot for state, which should let the new serializer be considered
        // compatible as is
        TypeSerializerSchemaCompatibility<TestType> schemaCompatibility =
            testProvider.SetPreviousSerializerSnapshotForRestoredState(V1Serializer.SnapshotConfiguration());
        Assert.True(schemaCompatibility.IsCompatibleAsIs());

        Assert.IsType<TestType.V1TestTypeSerializer>(testProvider.CurrentSchemaSerializer());
        Assert.IsType<TestType.V1TestTypeSerializer>(testProvider.PreviousSchemaSerializer());
    }

    [Fact]
    public void TestEagerlyRegisterCompatibleAfterMigrationSerializer()
    {
        StateSerializerProvider<TestType> testProvider =
            StateSerializerProvider.FromNewRegisteredSerializer(new TestType.V2TestTypeSerializer());

        // set previous serializer snapshot for state, which should let the new serializer be considered
        // compatible after migration
        TypeSerializerSchemaCompatibility<TestType> schemaCompatibility =
            testProvider.SetPreviousSerializerSnapshotForRestoredState(V1Serializer.SnapshotConfiguration());
        Assert.True(schemaCompatibility.IsCompatibleAfterMigration());

        Assert.IsType<TestType.V2TestTypeSerializer>(testProvider.CurrentSchemaSerializer());
        Assert.IsType<TestType.V1TestTypeSerializer>(testProvider.PreviousSchemaSerializer());
    }

    [Fact]
    public void TestEagerlyRegisterNewSerializerRequiringReconfiguration()
    {
        StateSerializerProvider<TestType> testProvider =
            StateSerializerProvider.FromNewRegisteredSerializer(
                new TestType.ReconfigurationRequiringTestTypeSerializer());

        // set previous serializer snapshot, which should let the new serializer be considered to require
        // reconfiguration, and verify that the resulting current schema serializer is the reconfigured one
        TypeSerializerSchemaCompatibility<TestType> schemaCompatibility =
            testProvider.SetPreviousSerializerSnapshotForRestoredState(V1Serializer.SnapshotConfiguration());
        Assert.True(schemaCompatibility.IsCompatibleWithReconfiguredSerializer());
        Assert.IsType<TestType.V1TestTypeSerializer>(testProvider.CurrentSchemaSerializer());
    }

    [Fact]
    public void TestEagerlyRegisterIncompatibleSerializer()
    {
        StateSerializerProvider<TestType> testProvider =
            StateSerializerProvider.FromNewRegisteredSerializer(
                new TestType.IncompatibleTestTypeSerializer());

        // set previous serializer snapshot for state, which should let the new serializer be considered
        // incompatible
        TypeSerializerSchemaCompatibility<TestType> schemaCompatibility =
            testProvider.SetPreviousSerializerSnapshotForRestoredState(V1Serializer.SnapshotConfiguration());
        Assert.True(schemaCompatibility.IsIncompatible());

        // a serializer for the current schema will no longer be accessible
        Assert.Throws<InvalidOperationException>(testProvider.CurrentSchemaSerializer);
    }

    // --------------------------------------------------------------------------------
    //  Utilities
    // --------------------------------------------------------------------------------

    private sealed class ExceptionThrowingSerializerSnapshot : TypeSerializerSnapshot<string>
    {
        public override int CurrentVersion => throw new NotSupportedException();

        public override TypeSerializer<string> RestoreSerializer() => throw new NotSupportedException();

        public override void WriteSnapshot(IDataOutputView output) => throw new NotSupportedException();

        public override void ReadSnapshot(int readVersion, IDataInputView input) =>
            throw new NotSupportedException();

        public override TypeSerializerSchemaCompatibility<string> ResolveSchemaCompatibility(
            TypeSerializerSnapshot<string> oldSerializerSnapshot) => throw new NotSupportedException();
    }
}
