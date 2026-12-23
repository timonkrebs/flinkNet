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
using FlinkNet.Api.TypeUtils.Runtime;
using FlinkNet.Tests.Api.Common.TypeUtils;
using Xunit;

namespace FlinkNet.Tests.Api.TypeUtils.Runtime;

/// <summary>A <see cref="TypeSerializerUpgradeTestBase"/> for the <see cref="PojoSerializer{T}"/> with
/// records.</summary>
public class PojoRecordSerializerUpgradeTest : TypeSerializerUpgradeTestBase
{
    [Fact]
    public void TestPojoToRecord() =>
        AssertUpgrade(
            CreateSerializer<Version1.PojoToRecord>(),
            new Version1.PojoToRecord { Id = 911108, Name = "Gordon" },
            CreateSerializer<Version2.PojoToRecord>(),
            Compatibility.AsIs,
            expectedData: new Version2.PojoToRecord(911108, "Gordon"),
            newData: new Version2.PojoToRecord(1, "a"));

    [Fact]
    public void TestRecordMigration() =>
        AssertUpgrade(
            CreateSerializer<Version1.MigratedRecord>(),
            new Version1.MigratedRecord(911108, "Gordon"),
            CreateSerializer<Version2.MigratedRecord>(),
            Compatibility.AfterMigration,
            expectedData: new Version2.MigratedRecord("Gordon", 0, null),
            newData: new Version2.MigratedRecord("a", 1, "b"));

    /// <summary>PORT NOTE: Java fails with an <c>ArrayIndexOutOfBoundsException</c> here, because the
    /// remaining fields are in alphabetical order.</summary>
    [Fact]
    public void TestRemovedField() =>
        AssertUpgrade(
            CreateSerializer<Version1.RecordWithRemovedField>(),
            new Version1.RecordWithRemovedField(1, "a", 2),
            CreateSerializer<Version2.RecordWithRemovedField>(),
            Compatibility.AfterMigration,
            expectedData: new Version2.RecordWithRemovedField("a", 2),
            newData: new Version2.RecordWithRemovedField("b", 3));

    /// <summary>PORT NOTE: Java's records cannot declare default values.</summary>
    [Fact]
    public void TestDefaultValueOfNewField() =>
        AssertUpgrade(
            CreateSerializer<Version1.RecordWithDefault>(),
            new Version1.RecordWithDefault(1),
            CreateSerializer<Version2.RecordWithDefault>(),
            Compatibility.AfterMigration,
            expectedData: new Version2.RecordWithDefault(1),
            newData: new Version2.RecordWithDefault(2, "a", 3) { Extra = 4 });

    private static PojoSerializer<T> CreateSerializer<T>()
        where T : class =>
        Assert.IsType<PojoSerializer<T>>(
            TypeInformation.Of<T>().CreateSerializer(new SerializerConfigImpl()));

    /// <summary>The classes before the upgrade.</summary>
    public static class Version1
    {
        public class PojoToRecord
        {
            public int Id;
            public string? Name;
        }

        public record MigratedRecord(int Id, string? Name);

        public record RecordWithRemovedField(int Id, string? Name, int Total);

        public record RecordWithDefault(int Id);
    }

    /// <summary>The classes after the upgrade.</summary>
    public static class Version2
    {
        public record PojoToRecord(int Id, string? Name);

        public record MigratedRecord(string? Name, int Age, string? NewField);

        public record RecordWithRemovedField(string? Name, int Total);

        public record RecordWithDefault(int Id, string? Currency = "CHF", int Count = 1)
        {
            public int Extra { get; init; } = 5;
        }
    }
}
