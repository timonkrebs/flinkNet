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

using FlinkNet.Api.Common;
using FlinkNet.Api.Common.Operators;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.TypeUtils;
using FlinkNet.Api.TypeUtils.Runtime;
using FlinkNet.Tests.Api.Common.TypeUtils;
using FlinkNet.Types;
using Xunit;

namespace FlinkNet.Tests.Api.TypeUtils;

/// <summary>Test for <see cref="RowTypeInfo"/>.</summary>
public class RowTypeInfoTest : TypeInformationTestBase
{
    private static readonly TypeInformation[] TypeList =
    [
        BasicTypeInfo.IntTypeInfo,
        new RowTypeInfo(BasicTypeInfo.ShortTypeInfo, BasicTypeInfo.BigDecTypeInfo),
        BasicTypeInfo.StringTypeInfo,
    ];

    protected override TypeInformation[] GetTestData() =>
    [
        new RowTypeInfo(BasicTypeInfo.IntTypeInfo, BasicTypeInfo.StringTypeInfo),
        new RowTypeInfo(BasicTypeInfo.IntTypeInfo, BasicTypeInfo.BooleanTypeInfo),
        new RowTypeInfo(TypeList),
        new RowTypeInfo([BasicTypeInfo.IntTypeInfo, BasicTypeInfo.IntTypeInfo], ["int", "int2"]),
    ];

    [Fact]
    public void TestWrongNumberOfFieldNames()
    {
        // number of field names should be equal to number of types, go fail
        var e = Assert.Throws<ArgumentException>(() => new RowTypeInfo(TypeList, ["int", "string"]));
        Assert.Equal("Number of field types and names is different.", e.Message);
    }

    [Fact]
    public void TestDuplicateCustomFieldNames()
    {
        // field names should not be the same, go fail
        var e = Assert.Throws<ArgumentException>(
            () => new RowTypeInfo(TypeList, ["int", "string", "string"]));
        Assert.Equal("Field names are not unique.", e.Message);
    }

    [Fact]
    public void TestCustomFieldNames()
    {
        string[] fieldNames = ["int", "row", "string"];
        var typeInfo1 = new RowTypeInfo(TypeList, fieldNames);
        Assert.Equal(new[] { "int", "row", "string" }, typeInfo1.GetFieldNames());

        Assert.Equal(BasicTypeInfo.StringTypeInfo, typeInfo1.GetTypeAt("string"));
        Assert.Equal(BasicTypeInfo.StringTypeInfo, typeInfo1.GetTypeAt(2));
        Assert.Equal(BasicTypeInfo.ShortTypeInfo, typeInfo1.GetTypeAt("row.0"));
        Assert.Equal(BasicTypeInfo.BigDecTypeInfo, typeInfo1.GetTypeAt("row.f1"));

        // change the names in fieldNames
        fieldNames[1] = "composite";
        var typeInfo2 = new RowTypeInfo(TypeList, fieldNames);
        // make sure the field names are deep copied
        Assert.Equal(new[] { "int", "row", "string" }, typeInfo1.GetFieldNames());
        Assert.Equal(new[] { "int", "composite", "string" }, typeInfo2.GetFieldNames());
    }

    [Fact]
    public void TestGetFlatFields()
    {
        var typeInfo1 = new RowTypeInfo(TypeList, ["int", "row", "string"]);

        Assert.Equal(
            [(1, BasicTypeInfo.ShortTypeInfo), (2, BasicTypeInfo.BigDecTypeInfo)],
            GetFlatFields(typeInfo1, "row.*"));
        Assert.Equal([(3, BasicTypeInfo.StringTypeInfo)], GetFlatFields(typeInfo1, "string"));
    }

    [Fact]
    public void TestGetTypeAt()
    {
        var typeInfo = new RowTypeInfo(TypeList);

        Assert.Equal(new[] { "f0", "f1", "f2" }, typeInfo.GetFieldNames());

        Assert.Equal(BasicTypeInfo.StringTypeInfo, typeInfo.GetTypeAt("f2"));
        Assert.Equal(BasicTypeInfo.ShortTypeInfo, typeInfo.GetTypeAt("f1.f0"));
        Assert.Equal(BasicTypeInfo.BigDecTypeInfo, typeInfo.GetTypeAt("f1.1"));
    }

    [Fact]
    public void TestNestedRowTypeInfo()
    {
        var typeInfo = new RowTypeInfo(TypeList);
        Assert.Equal("Row(f0: Int16, f1: Decimal)", typeInfo.GetTypeAt("f1").ToString());
        Assert.Equal("Int16", typeInfo.GetTypeAt("f1.f0").ToString());
    }

    [Fact]
    public void TestSchemaEquals()
    {
        var row1 = new RowTypeInfo(
            [BasicTypeInfo.IntTypeInfo, BasicTypeInfo.StringTypeInfo], ["field1", "field2"]);
        var row2 = new RowTypeInfo(
            [BasicTypeInfo.IntTypeInfo, BasicTypeInfo.StringTypeInfo], ["field1", "field2"]);
        Assert.True(row1.SchemaEquals(row2));

        var other1 = new RowTypeInfo(
            [BasicTypeInfo.IntTypeInfo, BasicTypeInfo.StringTypeInfo], ["otherField", "field2"]);
        var other2 = new RowTypeInfo(
            [BasicTypeInfo.LongTypeInfo, BasicTypeInfo.StringTypeInfo], ["field1", "field2"]);
        Assert.False(row1.SchemaEquals(other1));
        Assert.False(row1.SchemaEquals(other2));
        Assert.False(row1.SchemaEquals(null));

        // the names do not matter for the equality
        Assert.Equal(row1, other1);
        Assert.Equal(row1.GetHashCode(), other1.GetHashCode());
    }

    // --- not in the Java test ---

    [Fact]
    public void TestProperties()
    {
        var typeInfo = new RowTypeInfo(TypeList, ["int", "row", "string"]);

        Assert.True(typeInfo.IsTupleType);
        Assert.False(typeInfo.IsBasicType);
        Assert.Equal(typeof(Row), typeInfo.TypeClass);
        Assert.Equal(3, typeInfo.Arity);
        Assert.Equal(4, typeInfo.TotalFields);
        Assert.True(typeInfo.IsKeyType);
        Assert.Equal(
            "Row(int: Int32, row: Row(f0: Int16, f1: Decimal), string: String)", typeInfo.ToString());
        Assert.Equal(1, typeInfo.GetFieldIndex("row"));
        Assert.Equal(-1, typeInfo.GetFieldIndex("f1"));
        Assert.True(typeInfo.HasField("row"));
        Assert.False(typeInfo.HasField("f1"));

        // the array that it returns is a copy
        typeInfo.GetFieldNames()[0] = "changed";
        Assert.Equal("int", typeInfo.GetFieldNames()[0]);

        var empty = new RowTypeInfo();
        Assert.Equal("Row", empty.ToString());
        Assert.Equal(0, empty.Arity);
    }

    [Fact]
    public void TestFieldNameIsNull()
    {
        var e = Assert.Throws<ArgumentException>(() => new RowTypeInfo(TypeList, ["int", null!, "string"]));
        Assert.Equal("A field name is null.", e.Message);
        Assert.Throws<ArgumentNullException>(() => new RowTypeInfo(TypeList, null!));
    }

    [Fact]
    public void TestInvalidFieldExpressions()
    {
        var typeInfo = new RowTypeInfo(TypeList, ["int", "row", "string"]);
        const string Type = "Row(int: Int32, row: Row(f0: Int16, f1: Decimal), string: String)";

        // in Java, these are an IndexOutOfBoundsException without a message
        AssertInvalid("f0", $"Unable to find field \"f0\" in type {Type}.");
        AssertInvalid("3", $"Unable to find field \"3\" in type {Type}.");
        AssertInvalid("row.f2", "Unable to find field \"f2\" in type Row(f0: Int16, f1: Decimal).");

        AssertInvalid("int.x", "Nested field expression \"x\" not possible on atomic type Int32.");
        AssertInvalid(
            "name x",
            "Invalid format of Row field expression \"name x\".",
            "Invalid Row field reference \"name x\".");
        AssertInvalid(
            "row.*", "Wildcard expressions are not allowed here.", flatFieldsMessage: null);

        void AssertInvalid(string expression, string message, string? flatFieldsMessage = "")
        {
            var e = Assert.Throws<InvalidFieldReferenceException>(() => typeInfo.GetTypeAt(expression));
            Assert.Equal(message, e.Message);
            if (flatFieldsMessage is not null)
            {
                e = Assert.Throws<InvalidFieldReferenceException>(
                    () => typeInfo.GetFlatFields(expression, 0, []));
                Assert.Equal(flatFieldsMessage == "" ? message : flatFieldsMessage, e.Message);
            }
        }
    }

    [Fact]
    public void TestProjectFields()
    {
        var typeInfo = new RowTypeInfo(TypeList, ["int", "row", "string"]);

        RowTypeInfo projected = RowTypeInfo.ProjectFields(typeInfo, [2, 0]);

        Assert.Equal("Row(string: String, int: Int32)", projected.ToString());
        Assert.Equal("Row", RowTypeInfo.ProjectFields(typeInfo, []).ToString());
        Assert.Throws<IndexOutOfRangeException>(() => RowTypeInfo.ProjectFields(typeInfo, [3]));
    }

    [Fact]
    public void TestCreateComparator()
    {
        var config = new ExecutionConfig();
        var typeInfo = new RowTypeInfo(TypeList);

        TypeComparator<Row> comparator = typeInfo.CreateComparator([0, 3], [true, false], 0, config);
        Assert.IsType<RowComparator>(comparator);
        Assert.True(comparator.Compare(Row.Of(1, null, "a"), Row.Of(1, null, "b")) > 0);
        Assert.True(comparator.Compare(Row.Of(1, null, "a"), Row.Of(2, null, "a")) < 0);

        // the flat fields start at another number if the row is a field of another type
        comparator = typeInfo.CreateComparator([5], [true], 5, config);
        Assert.True(comparator.Compare(Row.Of(1, null, "a"), Row.Of(2, null, "a")) < 0);

        Assert.Throws<ArgumentException>(() => typeInfo.CreateComparator([0], [true, false], 0, config));
        Assert.Throws<ArgumentException>(() => typeInfo.CreateComparator([4], [true], 0, config));
    }

    [Fact]
    public void TestKeyExpressions()
    {
        var typeInfo = new RowTypeInfo(TypeList, ["int", "row", "string"]);

        Assert.Equal(new[] { 3, 1, 2 }, Compute("string", "row"));
        Assert.Equal(new[] { 2, 0 }, Compute("row.f1", "0"));
        Assert.Equal(new[] { 0, 1, 2, 3 }, Compute("*"));
        Assert.Throws<InvalidFieldReferenceException>(() => new ExpressionKeys<Row>("unknown", typeInfo));

        int[] Compute(params string[] expressions) =>
            new ExpressionKeys<Row>(expressions, typeInfo).ComputeLogicalKeyPositions();
    }

    private static (int Position, TypeInformation Type)[] GetFlatFields(
        RowTypeInfo typeInfo, string expression)
    {
        var result = new List<FlatFieldDescriptor>();
        typeInfo.GetFlatFields(expression, 0, result);
        return result.Select(field => (field.Position, field.Type)).ToArray();
    }
}
