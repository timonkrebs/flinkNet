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
using Xunit;
using static FlinkNet.Tests.Api.Common.TypeUtils.SerializerTestUtils;

namespace FlinkNet.Tests.Api.Common.TypeUtils.Base;

/// <summary>Tests for the <see cref="EnumSerializer{T}"/>.</summary>
public class EnumSerializerTest : SerializerTestBase<EnumSerializerTest.PublicEnum>
{
    private static readonly PublicEnum[] PublicEnumValues =
    [
        PublicEnum.Foo,
        PublicEnum.Bar,
        PublicEnum.Peter,
        PublicEnum.Nathaniel,
        PublicEnum.Emma,
        PublicEnum.Paula,
    ];

    protected override TypeSerializer<PublicEnum> CreateSerializer() => new EnumSerializer<PublicEnum>();

    protected override int ExpectedLength => 4;

    protected override PublicEnum[] GetTestData() => PublicEnumValues;

    [Fact]
    public void TestEmptyEnum()
    {
        ArgumentException e = Assert.Throws<ArgumentException>(() => new EnumSerializer<EmptyEnum>());
        Assert.Equal("The enum '" + typeof(EmptyEnum) + "' has no constants.", e.Message);
    }

    [Fact]
    public void TestReconfiguration()
    {
        // mock the previous ordering of enum constants to be BAR, PAULA, NATHANIEL
        PublicEnum[] mockPreviousOrder = [PublicEnum.Bar, PublicEnum.Paula, PublicEnum.Nathaniel];

        // now, the actual order of FOO, BAR, PETER, NATHANIEL, EMMA, PAULA will be the "new wrong order"
        var serializer = new EnumSerializer<PublicEnum>();

        // verify that the serializer is first using the "wrong order" (i.e., the initial new
        // configuration)
        AssertValues(PublicEnumValues, serializer);

        // reconfigure and verify compatibility
        TypeSerializerSchemaCompatibility<PublicEnum> compatibility =
            serializer
                .SnapshotConfiguration()
                .ResolveSchemaCompatibility(
                    new EnumSerializer<PublicEnum>.EnumSerializerSnapshot(mockPreviousOrder));
        Assert.True(compatibility.IsCompatibleWithReconfiguredSerializer());

        // after reconfiguration, the order should be first the original BAR, PAULA, NATHANIEL,
        // followed by the "new enum constants" FOO, PETER, EMMA
        PublicEnum[] expectedOrder =
        [
            PublicEnum.Bar,
            PublicEnum.Paula,
            PublicEnum.Nathaniel,
            PublicEnum.Foo,
            PublicEnum.Peter,
            PublicEnum.Emma,
        ];
        var configuredSerializer =
            Assert.IsType<EnumSerializer<PublicEnum>>(compatibility.GetReconfiguredSerializer());
        AssertValues(expectedOrder, configuredSerializer);
        Assert.NotEqual(serializer, configuredSerializer);

        // the snapshot of the reconfigured serializer contains the new order
        TypeSerializerSnapshot<PublicEnum> snapshot = WriteAndReadSnapshot(configuredSerializer);
        Assert.Equal(configuredSerializer, snapshot.RestoreSerializer());
        Assert.Equal(
            configuredSerializer,
            serializer.SnapshotConfiguration()
                .ResolveSchemaCompatibility(snapshot)
                .GetReconfiguredSerializer());
    }

    [Fact]
    public void TestConfigurationSnapshotSerialization()
    {
        var serializer = new EnumSerializer<PublicEnum>();
        TypeSerializerSnapshot<PublicEnum> restoredConfig = WriteAndReadSnapshot(serializer);

        Assert.True(
            serializer
                .SnapshotConfiguration()
                .ResolveSchemaCompatibility(restoredConfig)
                .IsCompatibleAsIs());
        Assert.Equal(serializer, restoredConfig.RestoreSerializer());
        Assert.Equal(3, restoredConfig.CurrentVersion);
    }

    // --------------------------------------------------------------------------------------------
    //  Numbers of the constants (Java's enums do not have any)
    // --------------------------------------------------------------------------------------------

    /// <summary>The constants are in the order of their numbers, and not in that of their
    /// declaration.</summary>
    [Fact]
    public void TestNumberedConstants()
    {
        var serializer = new EnumSerializer<Numbered>();
        AssertValues([Numbered.Lowest, Numbered.Third, Numbered.First, Numbered.Second], serializer);
        Assert.Equal([0, 0, 0, 1], Write(serializer, Numbered.Third));
        Assert.Equal(Numbered.Third, Read(serializer, [0, 0, 0, 1]));
        Assert.Equal(Numbered.Lowest, serializer.CreateInstance());
    }

    /// <summary>The type of the numbers can be any integer type, and does not affect the
    /// format.</summary>
    [Fact]
    public void TestUnderlyingTypes()
    {
        AssertValues([SByteEnum.Negative, SByteEnum.Positive], new EnumSerializer<SByteEnum>());
        AssertValues([ULongEnum.Zero, ULongEnum.Max], new EnumSerializer<ULongEnum>());
        Assert.Equal([0, 0, 0, 1], Write(new EnumSerializer<SByteEnum>(), SByteEnum.Positive));
        Assert.Equal([0, 0, 0, 1], Write(new EnumSerializer<ULongEnum>(), ULongEnum.Max));
    }

    /// <summary>Two names for the same number are one constant.</summary>
    [Fact]
    public void TestConstantsWithSameNumber()
    {
        var serializer = new EnumSerializer<WithAlias>();
        AssertValues([WithAlias.None, WithAlias.Active, WithAlias.Closed], serializer);
        Assert.Equal(serializer, WriteAndReadSnapshot(serializer).RestoreSerializer());
        Assert.Equal([0, 0, 0, 1], Write(serializer, WithAlias.Enabled));
    }

    /// <summary>Only constants can be serialized. Combined flags have no ordinal of their own.</summary>
    [Theory]
    [InlineData(Access.Read | Access.Write, "Read, Write")]
    [InlineData((Access)0, "0")]
    [InlineData((Access)8, "8")]
    public void TestValueWithoutConstant(Access value, string name)
    {
        var serializer = new EnumSerializer<Access>();
        ArgumentException e = Assert.Throws<ArgumentException>(() => Write(serializer, value));
        Assert.Equal(
            "The value '" + name + "' is not a constant of the enum '" + typeof(Access) + "'.", e.Message);
    }

    [Fact]
    public void TestCombinedFlagsWithConstant()
    {
        var serializer = new EnumSerializer<Access>();
        Assert.Equal(Access.ReadExecute, Read(serializer, Write(serializer, Access.Read | Access.Execute)));
    }

    // --------------------------------------------------------------------------------------------

    [Fact]
    public void TestEqualsAndToString()
    {
        Assert.Equal<object>(new EnumSerializer<Access>(), new EnumSerializer<Access>());
        Assert.Equal(
            new EnumSerializer<Access>().GetHashCode(), new EnumSerializer<Access>().GetHashCode());
        Assert.NotEqual<object>(new EnumSerializer<Access>(), new EnumSerializer<Numbered>());
        Assert.Equal(
            "EnumSerializer{enumClass=" + typeof(SByteEnum) + ", values=[Negative, Positive]}",
            new EnumSerializer<SByteEnum>().ToString());
    }

    private static void AssertValues<T>(T[] expected, EnumSerializer<T> serializer)
        where T : struct, Enum
    {
        Assert.Equal(expected, serializer.Values);
        Assert.Equal(Enumerable.Range(0, expected.Length), expected.Select(serializer.GetOrdinal));
        Assert.Equal(expected, expected.Select(value => Read(serializer, Write(serializer, value))));
    }

    // --------------------------------------------------------------------------------------------
    //  Test enums
    // --------------------------------------------------------------------------------------------

    public enum PublicEnum
    {
        Foo,
        Bar,
        Peter,
        Nathaniel,
        Emma,
        Paula,
    }

    private enum EmptyEnum
    {
    }

    private enum Numbered
    {
        First = 1,
        Second = 2,
        Third = 0,
        Lowest = -1,
    }

    private enum SByteEnum : sbyte
    {
        Positive = 1,
        Negative = -1,
    }

    private enum ULongEnum : ulong
    {
        Max = ulong.MaxValue,
        Zero = 0,
    }

    private enum WithAlias
    {
        None,
        Active,
        Enabled = Active,
        Closed,
    }

    [Flags]
    public enum Access
    {
        Read = 1,
        Write = 2,
        Execute = 4,
        ReadExecute = Read | Execute,
    }
}
