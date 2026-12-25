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
using FlinkNet.Tests.Api.Common.TypeUtils;
using FlinkNet.Tests.TestUtils.Migration;
using FlinkNet.Types;
using Xunit;
using static FlinkNet.Tests.Api.Common.TypeUtils.SerializerTestUtils;

namespace FlinkNet.Tests.Api.TypeUtils.Runtime;

/// <summary>A <see cref="TypeSerializerUpgradeTestBase"/> for <see cref="RowSerializer"/>. See
/// <see cref="FlinkSerializedDataTest"/> for the data of earlier versions of Flink.</summary>
public class RowSerializerUpgradeTest : TypeSerializerUpgradeTestBase
{
    [Fact]
    public void TestRowSerializer() =>
        AssertUpgrade(
            CreateRowSerializer(),
            Row.Of(null, 42L, "My string.", null),
            CreateRowSerializer(),
            Compatibility.AsIs,
            expectedData: Row.Of(null, 42L, "My string.", null),
            newData: Row.OfKind(RowKind.Delete, "a", 1L, "b", "c"));

    [Fact]
    public void TestRowKindAdded() =>
        AssertUpgrade(
            new RowSerializer([IntSerializer.Instance, IntSerializer.Instance], null, supportsRowKind: false),
            Row.OfKind(RowKind.Delete, 1, null),
            new RowSerializer([IntSerializer.Instance, IntSerializer.Instance]),
            Compatibility.AfterMigration,
            expectedData: Row.Of(1, null),
            newData: Row.OfKind(RowKind.Delete, 1, 2));

    // --- not in the Java test ---

    [Fact]
    public void TestOtherFieldTypes()
    {
        TypeSerializerSnapshot<Row> snapshot =
            WriteAndReadSnapshot(new RowSerializer([IntSerializer.Instance]));

        Assert.True(Resolve(new RowSerializer([LongSerializer.Instance])).IsIncompatible());
        Assert.True(
            Resolve(new RowSerializer([IntSerializer.Instance, IntSerializer.Instance])).IsIncompatible());

        TypeSerializerSchemaCompatibility<Row> Resolve(RowSerializer serializer) =>
            serializer.SnapshotConfiguration().ResolveSchemaCompatibility(snapshot);
    }

    /// <summary>In Java, the reconfigured serializer does not know the names of the fields.</summary>
    [Fact]
    public void TestFieldNamesSurviveReconfiguration()
    {
        AssertUpgrade(
            new RowSerializer([new EnumSerializer<Version1.Color>()]),
            Row.Of(Version1.Color.Green),
            new RowSerializer([new EnumSerializer<Version2.Color>()]),
            Compatibility.WithReconfiguredSerializer,
            expectedData: Row.Of(Version2.Color.Green),
            newData: Row.Of(Version2.Color.Red));

        byte[] snapshotData = WriteSnapshot(
            new RowSerializer([new EnumSerializer<Version1.Color>()]).SnapshotConfiguration());
        BinaryReplacement.Replace(snapshotData, "+Version1+", "+Version2+");
        TypeSerializer<Row> serializer =
            new RowTypeInfo([new EnumTypeInfo<Version2.Color>()], ["color"])
                .CreateSerializer(new SerializerConfigImpl());
        TypeSerializerSchemaCompatibility<Row> compatibility = serializer.SnapshotConfiguration()
            .ResolveSchemaCompatibility((TypeSerializerSnapshot<Row>)ReadSnapshot(snapshotData));

        Assert.True(compatibility.IsCompatibleWithReconfiguredSerializer());
        TypeSerializer<Row> reconfigured = compatibility.GetReconfiguredSerializer();
        Row named = Row.WithNames();
        named["color"] = Version2.Color.Blue;
        Row row = Read(reconfigured, Write(reconfigured, named));
        Assert.Equal(Version2.Color.Blue, row["color"]);

        // the names are not a part of a written snapshot, as in Java
        Assert.Null(
            WriteAndReadSnapshot(reconfigured).RestoreSerializer().CreateInstance().GetFieldNames(true));
    }

    private static RowSerializer CreateRowSerializer() =>
        (RowSerializer)new RowTypeInfo(
                BasicTypeInfo.StringTypeInfo,
                BasicTypeInfo.LongTypeInfo,
                BasicTypeInfo.StringTypeInfo,
                BasicTypeInfo.StringTypeInfo)
            .CreateSerializer(new SerializerConfigImpl());

    private static class Version1
    {
        public enum Color { Red, Green }
    }

    private static class Version2
    {
        public enum Color { Blue, Green, Red }
    }
}
