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
using FlinkNet.Tests.TestUtils.Migration;
using Xunit;
using static FlinkNet.Api.Common.TypeUtils.CompositeTypeSerializerUtil;

namespace FlinkNet.Tests.Api.Common.TypeUtils;

/// <summary>Tests for the <see cref="CompositeTypeSerializerUtil"/>.</summary>
public class CompositeTypeSerializerUtilTest
{
    // ------------------------------------------------------------------------------------------
    //  Tests for CompositeTypeSerializerUtil.ConstructIntermediateCompatibilityResult
    // ------------------------------------------------------------------------------------------

    [Fact]
    public void TestCompatibleAsIsIntermediateCompatibilityResult()
    {
        TypeSerializerSnapshot[] previousSerializerSnapshots =
            [PreviousSnapshot("first serializer"), PreviousSnapshot("second serializer")];
        TypeSerializerSnapshot[] newSerializerSnapshots =
            [CompatibleAsIs("first serializer"), CompatibleAsIs("second serializer")];

        IntermediateCompatibilityResult<int> intermediateCompatibilityResult =
            ConstructIntermediateCompatibilityResult<int>(
                newSerializerSnapshots, previousSerializerSnapshots);

        Assert.True(intermediateCompatibilityResult.IsCompatibleAsIs());
        Assert.True(intermediateCompatibilityResult.GetFinalResult().IsCompatibleAsIs());
        Assert.Equal(
            newSerializerSnapshots.Select(snapshot => snapshot.RestoreSerializerUntyped()),
            intermediateCompatibilityResult.GetNestedSerializers());
    }

    [Fact]
    public void TestCompatibleWithReconfiguredSerializerIntermediateCompatibilityResult()
    {
        TypeSerializerSnapshot[] previousSerializerSnapshots = [PreviousSnapshot("a"), PreviousSnapshot("b")];
        TypeSerializerSnapshot[] newSerializerSnapshots =
            [CompatibleAsIs("a"), CompatibleAfterReconfiguration("b")];

        IntermediateCompatibilityResult<int> intermediateCompatibilityResult =
            ConstructIntermediateCompatibilityResult<int>(
                newSerializerSnapshots, previousSerializerSnapshots);

        TypeSerializer[] expectedReconfiguredNestedSerializers =
        [
            new SchemaCompatibilityTestingSerializer<int>(null, "a"),
            new SchemaCompatibilityTestingSerializer<int>(null, "b"),
        ];
        Assert.True(intermediateCompatibilityResult.IsCompatibleWithReconfiguredSerializer());
        Assert.Equal(
            expectedReconfiguredNestedSerializers, intermediateCompatibilityResult.GetNestedSerializers());
    }

    [Fact]
    public void TestCompatibleAfterMigrationIntermediateCompatibilityResult()
    {
        TypeSerializerSnapshot[] previousSerializerSnapshots =
            [PreviousSnapshot("a"), PreviousSnapshot("b"), PreviousSnapshot("c")];
        TypeSerializerSnapshot[] newSerializerSnapshots =
            [CompatibleAfterReconfiguration("a"), CompatibleAfterMigration("b"), CompatibleAsIs("c")];

        IntermediateCompatibilityResult<int> intermediateCompatibilityResult =
            ConstructIntermediateCompatibilityResult<int>(
                newSerializerSnapshots, previousSerializerSnapshots);

        Assert.True(intermediateCompatibilityResult.IsCompatibleAfterMigration());
        Assert.True(intermediateCompatibilityResult.GetFinalResult().IsCompatibleAfterMigration());
    }

    [Fact]
    public void TestIncompatibleIntermediateCompatibilityResult()
    {
        TypeSerializerSnapshot[] previousSerializerSnapshots =
            [PreviousSnapshot(), PreviousSnapshot(), PreviousSnapshot(), PreviousSnapshot()];
        TypeSerializerSnapshot[] newSerializerSnapshots =
            [CompatibleAsIs(), Incompatible(), CompatibleAfterReconfiguration(), CompatibleAfterMigration()];

        IntermediateCompatibilityResult<int> intermediateCompatibilityResult =
            ConstructIntermediateCompatibilityResult<int>(
                newSerializerSnapshots, previousSerializerSnapshots);

        Assert.True(intermediateCompatibilityResult.IsIncompatible());
        Assert.True(intermediateCompatibilityResult.GetFinalResult().IsIncompatible());
    }

    [Fact]
    public void TestGetFinalResultOnUndefinedReconfigureIntermediateCompatibilityResultFails()
    {
        IntermediateCompatibilityResult<int> intermediateCompatibilityResult =
            IntermediateCompatibilityResult<int>.UndefinedReconfigureResult([IntSerializer.Instance]);

        Assert.Throws<InvalidOperationException>(() => intermediateCompatibilityResult.GetFinalResult());
    }

    [Fact]
    public void TestGetNestedSerializersOnCompatibleAfterMigrationIntermediateCompatibilityResultFails()
    {
        IntermediateCompatibilityResult<int> intermediateCompatibilityResult =
            IntermediateCompatibilityResult<int>.DefinedCompatibleAfterMigrationResult();

        Assert.Throws<InvalidOperationException>(
            () => intermediateCompatibilityResult.GetNestedSerializers());
    }

    [Fact]
    public void TestGetNestedSerializersOnIncompatibleIntermediateCompatibilityResultFails()
    {
        IntermediateCompatibilityResult<int> intermediateCompatibilityResult =
            IntermediateCompatibilityResult<int>.DefinedIncompatibleResult();

        Assert.Throws<InvalidOperationException>(
            () => intermediateCompatibilityResult.GetNestedSerializers());
    }

    [Fact]
    public void TestDifferentNumberOfSnapshots() =>
        Assert.Throws<ArgumentException>(
            () => ConstructIntermediateCompatibilityResult<int>(
                [CompatibleAsIs(), CompatibleAsIs()], [PreviousSnapshot()]));

    // ------------------------------------------------------------------------------------------
    //  Tests for CompositeTypeSerializerUtil.DelegateCompatibilityCheckToNewSnapshot
    // ------------------------------------------------------------------------------------------

    [Fact]
    public void TestDelegateCompatibilityCheck()
    {
        var snapshot = new ListSerializerSnapshot<int>(new ListSerializer<int>(IntSerializer.Instance));

        Assert.True(
            DelegateCompatibilityCheckToNewSnapshot(
                snapshot, snapshot, IntSerializer.Instance.SnapshotConfiguration())
            .IsCompatibleAsIs());
        Assert.True(
            DelegateCompatibilityCheckToNewSnapshot(
                snapshot, snapshot, LongSerializer.Instance.SnapshotConfiguration())
            .IsIncompatible());
        Assert.Throws<ArgumentException>(() => DelegateCompatibilityCheckToNewSnapshot(snapshot, snapshot));
    }

    private static TypeSerializerSnapshot PreviousSnapshot(string? token = null) => Snapshot(null, token);

    private static TypeSerializerSnapshot CompatibleAsIs(string? token = null) =>
        Snapshot(TypeSerializerSchemaCompatibility<int>.CompatibleAsIs(), token);

    private static TypeSerializerSnapshot CompatibleAfterReconfiguration(string? token = null) =>
        Snapshot(
            TypeSerializerSchemaCompatibility<int>.CompatibleWithReconfiguredSerializer(
                new SchemaCompatibilityTestingSerializer<int>(null, token)),
            token);

    private static TypeSerializerSnapshot CompatibleAfterMigration(string? token = null) =>
        Snapshot(TypeSerializerSchemaCompatibility<int>.CompatibleAfterMigration(), token);

    private static TypeSerializerSnapshot Incompatible(string? token = null) =>
        Snapshot(TypeSerializerSchemaCompatibility<int>.Incompatible(), token);

    private static TypeSerializerSnapshot Snapshot(
        TypeSerializerSchemaCompatibility<int>? compatibility, string? token) =>
        new SchemaCompatibilityTestingSerializer<int>(compatibility, token).SnapshotConfiguration();
}
