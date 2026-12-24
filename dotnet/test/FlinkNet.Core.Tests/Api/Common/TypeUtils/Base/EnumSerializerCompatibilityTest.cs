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
using FlinkNet.Tests.TestUtils.Migration;
using Xunit;
using static FlinkNet.Tests.Api.Common.TypeUtils.SerializerTestUtils;

namespace FlinkNet.Tests.Api.Common.TypeUtils.Base;

/// <summary>
/// Checks which changes of an enum keep data compatible that an <see cref="EnumSerializer{T}"/> has
/// written.
///
/// <para>PORT NOTE: Java compiles the versions of the enum during the test. Here, they have the same name in
/// different classes (see <see cref="TypeSerializerUpgradeTestBase"/>).</para>
/// </summary>
public class EnumSerializerCompatibilityTest
{
    /// <summary>Check that identical enums don't require migration.</summary>
    [Fact]
    public void CheckIdenticalEnums()
    {
        TypeSerializerSchemaCompatibility<Version2.Identical> compatibility =
            CheckCompatibility<Version1.Identical, Version2.Identical>();
        Assert.True(compatibility.IsCompatibleAsIs());
    }

    /// <summary>Check that appending fields to the enum does not require migration.</summary>
    [Fact]
    public void CheckAppendedField() =>
        AssertReconfigured<Version1.Appended, Version2.Appended>(
            [Version2.Appended.A, Version2.Appended.B, Version2.Appended.C, Version2.Appended.D]);

    /// <summary>Check that removing enum fields makes the snapshot incompatible.</summary>
    [Fact]
    public void RemovingFieldShouldBeIncompatible()
    {
        InvalidOperationException e = Assert.Throws<InvalidOperationException>(
            CheckCompatibility<Version1.Removed, Version2.Removed>);
        Assert.Equal(
            "Could not create a restore serializer for the enum '" + typeof(Version2.Removed)
                + "', because it no longer has the constant 'B'.",
            e.Message);
    }

    /// <summary>Check that changing the enum field order don't require migration.</summary>
    [Fact]
    public void CheckDifferentFieldOrder() =>
        AssertReconfigured<Version1.Reordered, Version2.Reordered>(
            [Version2.Reordered.A, Version2.Reordered.B, Version2.Reordered.C]);

    /// <summary>The names matter, and not the numbers: another number is only another order.</summary>
    [Fact]
    public void CheckDifferentNumbers()
    {
        Assert.True(CheckCompatibility<Version1.Renumbered, Version2.Renumbered>().IsCompatibleAsIs());
        AssertReconfigured<Version1.Swapped, Version2.Swapped>([Version2.Swapped.A, Version2.Swapped.B]);
    }

    /// <summary>A new constant between the others gets the next ordinal.</summary>
    [Fact]
    public void CheckInsertedField() =>
        AssertReconfigured<Version1.Inserted, Version2.Inserted>(
            [Version2.Inserted.A, Version2.Inserted.C, Version2.Inserted.B]);

    /// <summary>A constant can be renamed if the previous name stays, too.</summary>
    [Fact]
    public void CheckRenamedField() =>
        Assert.True(CheckCompatibility<Version1.Renamed, Version2.Renamed>().IsCompatibleAsIs());

    /// <summary>If two constants become one, both ordinals can still be read.</summary>
    [Fact]
    public void CheckMergedFields()
    {
        EnumSerializer<Version2.Merged> serializer = AssertReconfigured<Version1.Merged, Version2.Merged>(
            [Version2.Merged.A, Version2.Merged.B, Version2.Merged.C, Version2.Merged.D]);
        Assert.Equal(Version2.Merged.A, Version2.Merged.B);
        Assert.Equal(Version2.Merged.C, Read(serializer, [0, 0, 0, 2]));
        Assert.Equal([0, 0, 0, 2], Write(serializer, Version2.Merged.C));
        Assert.Equal(Version2.Merged.B, Read(serializer, Write(serializer, Version2.Merged.B)));
    }

    /// <summary>Another type is not compatible.</summary>
    [Fact]
    public void CheckOtherType()
    {
        TypeSerializerSnapshot enumSnapshot = new EnumSerializer<DayOfWeek>().SnapshotConfiguration();
        TypeSerializerSnapshot otherEnumSnapshot = new EnumSerializer<Order>().SnapshotConfiguration();
        TypeSerializerSnapshot intSnapshot = IntSerializer.Instance.SnapshotConfiguration();
        Assert.True(enumSnapshot.ResolveSchemaCompatibilityUntyped(otherEnumSnapshot).IsIncompatible());
        Assert.True(enumSnapshot.ResolveSchemaCompatibilityUntyped(intSnapshot).IsIncompatible());
        Assert.True(enumSnapshot.ResolveSchemaCompatibilityUntyped(new OtherSnapshot()).IsIncompatible());

        var output = new DataOutputSerializer(64);
        otherEnumSnapshot.WriteSnapshot(output);
        IOException e = Assert.Throws<IOException>(
            () => new EnumSerializer<DayOfWeek>.EnumSerializerSnapshot().ReadSnapshot(
                otherEnumSnapshot.CurrentVersion, new DataInputDeserializer(output.GetCopyOfBuffer())));
        Assert.Contains(typeof(Order).ToString(), e.Message);
    }

    // --------------------------------------------------------------------------------------------

    /// <summary>The snapshot of another serializer for the same enum.</summary>
    private sealed class OtherSnapshot() : SimpleTypeSerializerSnapshot<DayOfWeek>(() => null!);

    private static EnumSerializer<T> AssertReconfigured<TPrevious, T>(T[] expectedValues)
        where TPrevious : struct, Enum
        where T : struct, Enum
    {
        TypeSerializerSchemaCompatibility<T> compatibility = CheckCompatibility<TPrevious, T>();
        Assert.True(compatibility.IsCompatibleWithReconfiguredSerializer());
        var serializer = Assert.IsType<EnumSerializer<T>>(compatibility.GetReconfiguredSerializer());
        Assert.Equal(expectedValues, serializer.Values);
        return serializer;
    }

    private static TypeSerializerSchemaCompatibility<T> CheckCompatibility<TPrevious, T>()
        where TPrevious : struct, Enum
        where T : struct, Enum
    {
        byte[] data = WriteSnapshot(new EnumSerializer<TPrevious>().SnapshotConfiguration());
        BinaryReplacement.Replace(data, "+Version1+", "+Version2+");
        return new EnumSerializer<T>()
            .SnapshotConfiguration()
            .ResolveSchemaCompatibility((TypeSerializerSnapshot<T>)ReadSnapshot(data));
    }

    // --------------------------------------------------------------------------------------------

    private enum Order
    {
        Ascending,
        Descending,
    }

    private static class Version1
    {
        public enum Identical { A, B, C }

        public enum Appended { A, B, C }

        public enum Removed { A, B, C }

        public enum Reordered { A, B, C }

        public enum Renumbered { A, B }

        public enum Swapped { A, B }

        public enum Inserted { A, C }

        public enum Renamed { A, B }

        public enum Merged { A, B, C }
    }

    private static class Version2
    {
        public enum Identical { A, B, C }

        public enum Appended { A, B, C, D }

        public enum Removed { A, C }

        public enum Reordered { A, C, B }

        public enum Renumbered { A = 10, B = 20 }

        public enum Swapped { A = 1, B = 0 }

        public enum Inserted { A, B, C }

        public enum Renamed { A, New, B = New }

        public enum Merged { A, B = A, C, D }
    }
}
