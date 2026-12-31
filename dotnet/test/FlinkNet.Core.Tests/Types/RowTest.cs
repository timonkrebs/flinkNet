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

using System.Collections.Immutable;
using FlinkNet.Api.Tuples;
using FlinkNet.Types;
using Xunit;

namespace FlinkNet.Tests.Types;

/// <summary>Tests for <see cref="Row"/> and <see cref="RowUtils"/>.</summary>
public class RowTest
{
    [Fact]
    public void TestRowNamed()
    {
        Row row = Row.WithNames(RowKind.Delete);

        // test getters and setters
        row.SetField("a", 42);
        row.SetField("b", true);
        row.SetField("c", null);

        Assert.Equal(["a", "b", "c"], row.GetFieldNames(false)!);
        Assert.Equal(3, row.Arity);
        Assert.Equal(RowKind.Delete, row.Kind);
        Assert.Equal(42, row.GetField("a"));
        Assert.Equal(true, row.GetField("b"));
        Assert.Null(row.GetField("c"));

        // test toString
        Assert.Equal("-D{a=42, b=true, c=null}", row.ToString());

        // test override
        row.SetField("a", 13);
        row.SetField("c", "Hello");
        Assert.Equal(13, row.GetField("a"));
        Assert.Equal(true, row.GetField("b"));
        Assert.Equal("Hello", row.GetField("c"));

        // test equality
        Row otherRow1 = Row.WithNames(RowKind.Delete);
        otherRow1.SetField("a", 13);
        otherRow1.SetField("b", true);
        otherRow1.SetField("c", "Hello");
        AssertEqual(otherRow1, row);

        // test inequality
        Row otherRow2 = Row.WithNames(RowKind.Delete);
        otherRow2.SetField("a", 13);
        otherRow2.SetField("b", false); // diff here
        otherRow2.SetField("c", "Hello");
        AssertNotEqual(otherRow2, row);

        // test clear
        row.Clear();
        Assert.Equal(0, row.Arity);
        Assert.Empty(row.GetFieldNames(false)!);
        Assert.Equal("-D{}", row.ToString());

        // test invalid setter
        var e = Assert.Throws<ArgumentException>(() => row.SetField(0, 13));
        Assert.Contains("not supported in name-based field mode", e.Message);

        // test invalid getter
        e = Assert.Throws<ArgumentException>(() => row.GetField(0));
        Assert.Contains("not supported in name-based field mode", e.Message);
    }

    [Fact]
    public void TestRowPositioned()
    {
        Row row = Row.WithPositions(RowKind.Delete, 3);

        // test getters and setters
        row.SetField(0, 42);
        row.SetField(1, true);
        row.SetField(2, null);

        Assert.Null(row.GetFieldNames(false));
        Assert.Equal(3, row.Arity);
        Assert.Equal(RowKind.Delete, row.Kind);
        Assert.Equal(42, row.GetField(0));
        Assert.Equal(true, row.GetField(1));
        Assert.Null(row.GetField(2));

        // test toString
        Assert.Equal("-D[42, true, null]", row.ToString());

        // test override
        row.SetField(0, 13);
        row.SetField(2, "Hello");
        Assert.Equal(13, row.GetField(0));
        Assert.Equal(true, row.GetField(1));
        Assert.Equal("Hello", row.GetField(2));

        // test equality
        Row otherRow1 = Row.WithPositions(RowKind.Delete, 3);
        otherRow1.SetField(0, 13);
        otherRow1.SetField(1, true);
        otherRow1.SetField(2, "Hello");
        AssertEqual(otherRow1, row);

        // test inequality
        Row otherRow2 = Row.WithPositions(RowKind.Delete, 3);
        otherRow2.SetField(0, 13);
        otherRow2.SetField(1, false); // diff here
        otherRow2.SetField(2, "Hello");
        AssertNotEqual(otherRow2, row);

        // test clear
        row.Clear();
        Assert.Equal(3, row.Arity);
        Assert.Null(row.GetFieldNames(false));
        Assert.Equal("-D[null, null, null]", row.ToString());

        // test invalid setter
        var e = Assert.Throws<ArgumentException>(() => row.SetField("a", 13));
        Assert.Contains("not supported in position-based field mode", e.Message);

        // test invalid getter
        e = Assert.Throws<ArgumentException>(() => row.GetField("a"));
        Assert.Contains("not supported in position-based field mode", e.Message);
    }

    [Fact]
    public void TestRowNamedPositioned()
    {
        Row row = RowUtils.CreateRowWithNamedPositions(RowKind.Delete, new object?[3], PositionByName());

        // test getters and setters
        row.SetField(0, 42);
        row.SetField("b", true);
        row.SetField(2, null);

        Assert.Null(row.GetFieldNames(false));
        Assert.Equal(["a", "b", "c"], row.GetFieldNames(true)!);
        Assert.Equal(3, row.Arity);
        Assert.Equal(RowKind.Delete, row.Kind);
        Assert.Equal(42, row.GetField(0));
        Assert.Equal(true, row.GetField(1));
        Assert.Null(row.GetField("c"));

        // test toString
        Assert.Equal("-D[42, true, null]", row.ToString());

        // test override
        row.SetField("a", 13);
        row.SetField(2, "Hello");
        Assert.Equal(13, row.GetField(0));
        Assert.Equal(true, row.GetField("b"));
        Assert.Equal("Hello", row.GetField(2));

        // test equality
        Row otherRow1 = Row.WithPositions(RowKind.Delete, 3);
        otherRow1.SetField(0, 13);
        otherRow1.SetField(1, true);
        otherRow1.SetField(2, "Hello");
        AssertEqual(otherRow1, row);

        // test inequality
        Row otherRow2 = Row.WithPositions(RowKind.Delete, 3);
        otherRow2.SetField(0, 13);
        otherRow2.SetField(1, false); // diff here
        otherRow2.SetField(2, "Hello");
        AssertNotEqual(otherRow2, row);

        // test clear
        row.Clear();
        Assert.Equal(3, row.Arity);
        Assert.Equal(["a", "b", "c"], row.GetFieldNames(true)!);
        Assert.Equal("-D[null, null, null]", row.ToString());

        // test invalid setter
        var e = Assert.Throws<ArgumentException>(() => row.SetField("DOES_NOT_EXIST", 13));
        Assert.Equal(
            "Unknown field name 'DOES_NOT_EXIST' for mapping to a row position. "
                + "Available names are: [a, b, c]",
            e.Message);

        // test invalid getter
        e = Assert.Throws<ArgumentException>(() => row.GetField("DOES_NOT_EXIST"));
        Assert.Equal("Unknown field name 'DOES_NOT_EXIST' for mapping to a position.", e.Message);
    }

    [Fact]
    public void TestRowOf()
    {
        Row row1 = Row.Of(1, "hello", null, Tuple2.Of(2L, "hi"), true);
        Row row2 = Row.WithPositions(5);
        row2.SetField(0, 1);
        row2.SetField(1, "hello");
        row2.SetField(2, null);
        row2.SetField(3, new Tuple2<long, string>(2L, "hi"));
        row2.SetField(4, true);
        AssertEqual(row1, row2);
    }

    [Fact]
    public void TestRowCopyPositioned()
    {
        Row row = PositionedRow();
        Row copy = Row.Copy(row);
        AssertEqual(row, copy);
        Assert.NotSame(row, copy);
    }

    [Fact]
    public void TestRowCopyNamed()
    {
        Row row = NamedRow();
        Row copy = Row.Copy(row);
        AssertEqual(row, copy);
        Assert.NotSame(row, copy);
    }

    [Fact]
    public void TestRowProjectPositioned()
    {
        Row projected = Row.Project(PositionedRow(), [0, 2, 4]);

        Row expected = Row.WithPositions(3);
        expected.SetField(0, 1);
        expected.SetField(1, null);
        expected.SetField(2, "hello world");
        AssertEqual(expected, projected);
    }

    [Fact]
    public void TestRowProjectNamed()
    {
        Row projected = Row.Project(NamedRow(), ["a", "c", "e"]);

        Row expected = Row.WithNames();
        expected.SetField("a", 1);
        expected.SetField("c", null);
        expected.SetField("e", "hello world");
        AssertEqual(expected, projected);
    }

    [Fact]
    public void TestRowJoinPositioned()
    {
        var row1 = new Row(2);
        row1.SetField(0, 1);
        row1.SetField(1, "hello");
        var row2 = new Row(2);
        row2.SetField(0, null);
        row2.SetField(1, new Tuple2<int, string>(2, "hi"));
        var row3 = new Row(1);
        row3.SetField(0, "hello world");

        Row joinedRow = Row.Join(row1, row2, row3);

        AssertEqual(PositionedRow(), joinedRow);
    }

    [Fact]
    public void TestDeepEqualsAndHashCodePositioned()
    {
        Row originalRow = NestedRow([1, null, 3], [1, 2, 3], new int[][] { [1, 2, 3], [], [4, 5] });

        AssertEqual(originalRow, originalRow);
        // no diff
        AssertEqual(
            originalRow, NestedRow([1, null, 3], [1, 2, 3], new int[][] { [1, 2, 3], [], [4, 5] }));
        AssertNotEqual(
            originalRow,
            NestedRow([1, null, 3, 99], [1, 2, 3], new int[][] { [1, 2, 3], [], [4, 5] })); // diff here
        AssertNotEqual(
            originalRow,
            NestedRow([1, null, 3], [1, 2, 2], new int[][] { [1, 2, 3], [], [4, 5] })); // diff here
        AssertNotEqual(
            originalRow,
            NestedRow([1, null, 3], [1, 2, 3], new int?[][] { [1, 2, 3], [], [4, 5] })); // diff here

        static Row NestedRow(int?[] array, byte[] binary, object nestedArray) =>
            Row.OfKind(
                RowKind.Insert,
                true,
                array,
                new List<int?> { 1, null, 3 },
                new Dictionary<string, byte[]> { ["k1"] = binary, ["k2"] = [3, 4, 6] },
                new Dictionary<string, int>(),
                nestedArray,
                1.44);
    }

    [Fact]
    public void TestDeepEqualsCodeNamed()
    {
        Row named = Row.WithNames(RowKind.Delete);
        named.SetField("a", 12); // "b" is missing due to sparsity
        named.SetField("c", true);

        Row namedPositioned =
            RowUtils.CreateRowWithNamedPositions(RowKind.Delete, new object?[3], PositionByName());
        namedPositioned.SetField("a", 12);
        namedPositioned.SetField("b", null);
        namedPositioned.SetField("c", true);

        Assert.Equal(named, namedPositioned);
        Assert.Equal(namedPositioned, named);

        named.SetField("b", "Hello");
        Assert.NotEqual(named, namedPositioned);
        Assert.NotEqual(namedPositioned, named);
    }

    [Fact]
    public void TestDeepToString()
    {
        Row row = Row.WithNames(RowKind.UpdateBefore);
        row.SetField("a", 1);
        row.SetField("b", "hello");
        row.SetField("c", null);
        row.SetField("d", new Tuple2<int, string>(2, "hi"));
        row.SetField("e", "hello world");
        row.SetField("f", new int[]?[] { [1], null, [3, 4] });
        row.SetField("g", new bool?[]?[] { [true], null, [false, false] });
        row.SetField(
            "h",
            new Dictionary<string, int?[]?> { ["a"] = [1, 2, 3, 4], ["b"] = [], ["c"] = null });

        Assert.Equal(
            "-U{"
                + "a=1, "
                + "b=hello, "
                + "c=null, "
                + "d=(2,hi), "
                + "e=hello world, "
                + "f=[[1], null, [3, 4]], "
                + "g=[[true], null, [false, false]], "
                + "h={a=[1, 2, 3, 4], b=[], c=null}"
                + "}",
            row.ToString());
    }

    // --- not in the Java test ---

    [Fact]
    public void TestMissingFieldIsNull()
    {
        var positions = new Dictionary<string, int> { ["name"] = 0, ["age"] = 1 };
        Row ada36 = RowUtils.CreateRowWithNamedPositions(RowKind.Insert, ["Ada", 36], positions);
        Row ada = RowUtils.CreateRowWithNamedPositions(RowKind.Insert, ["Ada", null], positions);
        Row onlyName = Row.WithNames();
        onlyName["name"] = "Ada";

        // in Java, the missing age is overlooked
        Assert.False(ada36.Equals(onlyName));
        Assert.False(onlyName.Equals(ada36));

        Assert.True(ada.Equals(onlyName));
        Assert.True(onlyName.Equals(ada));

        // a name that the row with positions does not have
        onlyName["size"] = null;
        Assert.False(ada.Equals(onlyName));
        Assert.False(onlyName.Equals(ada));
    }

    [Fact]
    public void TestEqualityOfFieldModes()
    {
        Row positioned = Row.Of(1);
        Row named = Row.WithNames();
        named["a"] = 1;
        Row hybrid = RowUtils.CreateRowWithNamedPositions(RowKind.Insert, [1], new() { ["a"] = 0 });
        Row otherName = RowUtils.CreateRowWithNamedPositions(RowKind.Insert, [1], new() { ["b"] = 0 });

        Assert.False(positioned.Equals(named));
        Assert.False(named.Equals(positioned));
        AssertEqual(positioned, hybrid);
        // positions win over names
        AssertEqual(hybrid, otherName);
        Assert.False(named.Equals(otherName));

        Assert.False(positioned.Equals(null));
        Assert.False(positioned.Equals("1"));
        Assert.False(Row.WithPositions(0).Equals(Row.WithNames()));
        AssertNotEqual(Row.OfKind(RowKind.Insert, 1), Row.OfKind(RowKind.UpdateAfter, 1));

        hybrid.Kind = RowKind.Delete;
        Assert.False(hybrid.Equals(named));
        Assert.False(named.Equals(hybrid));
        AssertNotEqual(Row.Of(1), Row.Of(1, null));
        Assert.False(Row.Of(1).Equals(Row.Of(1L)));
        AssertNotEqual(Row.Of(Row.Of(1)), Row.Of(Row.OfKind(RowKind.Delete, 1)));
    }

    [Fact]
    public void TestIndexers()
    {
        Row row = RowUtils.CreateRowWithNamedPositions(RowKind.Insert, new object?[3], PositionByName());
        row[0] = "x";
        row["b"] = 2;

        Assert.Equal("x", row["a"]);
        Assert.Equal(2, row[1]);
        Assert.Null(row[2]);
        Assert.Equal("+I[x, 2, null]", row.ToString());

        Assert.Throws<ArgumentException>(() => row["d"]);
        Assert.Throws<ArgumentException>(() => row["d"] = 1);
        Assert.Throws<IndexOutOfRangeException>(() => row[3]);
        Assert.Throws<IndexOutOfRangeException>(() => row[-1] = 1);
        Assert.Throws<ArgumentException>(() => Row.WithNames()[0]);
        Assert.Throws<ArgumentException>(() => Row.WithPositions(1)["a"]);
        Assert.Null(Row.WithNames()["unknown"]);
    }

    [Fact]
    public void TestGetFieldAs()
    {
        Row row = Row.Of("hello", 1, null, new List<int> { 1 });
        Assert.Equal("hello", row.GetFieldAs<string>(0));
        Assert.Equal(1, row.GetFieldAs<int>(1));
        Assert.Equal(1, row.GetFieldAs<int?>(1));
        Assert.Equal(1, row.GetFieldAs<object>(1));
        Assert.Null(row.GetFieldAs<int?>(2));
        Assert.Null(row.GetFieldAs<string?>(2));
        Assert.Equal([1], row.GetFieldAs<IList<int>>(3));

        Row named = Row.WithNames();
        named["a"] = 5L;
        Assert.Equal(5L, named.GetFieldAs<long>("a"));
        Assert.Null(named.GetFieldAs<long?>("b"));

        var e = Assert.Throws<InvalidCastException>(() => row.GetFieldAs<int>(2));
        Assert.Equal(
            "The field at position 2 is null, which the non-nullable value type System.Int32 cannot "
                + "represent; use a nullable value type instead.",
            e.Message);
        e = Assert.Throws<InvalidCastException>(() => row.GetFieldAs<long>(1));
        Assert.Equal("The field at position 1 is of type System.Int32, not System.Int64.", e.Message);
        e = Assert.Throws<InvalidCastException>(() => named.GetFieldAs<int>("a"));
        Assert.Equal("The field 'a' is of type System.Int64, not System.Int32.", e.Message);
        Assert.Throws<InvalidCastException>(() => named.GetFieldAs<int>("b"));
    }

    [Fact]
    public void TestNamesKeepTheirOrder()
    {
        Row row = Row.WithNames();
        row["name"] = "Ada";
        row["id"] = 1;
        row["age"] = 36;
        row["name"] = "Grace";

        // in Java, the order depends on the hash codes of the names
        Assert.Equal("+I{name=Grace, id=1, age=36}", row.ToString());
        Assert.Equal(["name", "id", "age"], row.GetFieldNames(true)!);
        Assert.Equal(row.ToString(), Row.Copy(row).ToString());

        Row otherOrder = Row.WithNames();
        otherOrder["age"] = 36;
        otherOrder["id"] = 1;
        otherOrder["name"] = "Grace";
        AssertEqual(row, otherOrder);
    }

    [Fact]
    public void TestCopyIsIndependent()
    {
        Row hybrid = RowUtils.CreateRowWithNamedPositions(RowKind.Delete, [1, 2, 3], PositionByName());
        Row copy = Row.Copy(hybrid);
        Assert.Equal(hybrid, copy);
        copy["a"] = 5;
        copy.Kind = RowKind.Insert;
        Assert.Equal("+I[5, 2, 3]", copy.ToString());
        Assert.Equal("-D[1, 2, 3]", hybrid.ToString());

        Row named = NamedRow();
        named.Kind = RowKind.Delete;
        copy = Row.Copy(named);
        Assert.Equal(named, copy);
        copy["new"] = 5;
        Assert.Equal(6, copy.Arity);
        Assert.Equal(5, named.Arity);

        object?[] values = [1, 2];
        Row of = Row.Of(values);
        of[0] = 5;
        Assert.Equal(1, values[0]);
    }

    [Fact]
    public void TestProjectAndJoinKeepKind()
    {
        Row row = Row.OfKind(RowKind.UpdateAfter, "a", "b", "c");
        AssertEqual(Row.OfKind(RowKind.UpdateAfter, "c", "a", "c"), Row.Project(row, [2, 0, 2]));
        Assert.Equal(0, Row.Project(row, Array.Empty<int>()).Arity);
        AssertEqual(row, Row.Join(row));
        AssertEqual(Row.OfKind(RowKind.UpdateAfter, "a", "b", "c", 1), Row.Join(row, Row.Of(1)));

        // the names are not projected
        Row hybrid = RowUtils.CreateRowWithNamedPositions(RowKind.Insert, [1, 2, 3], PositionByName());
        Assert.Null(Row.Project(hybrid, [0]).GetFieldNames(true));

        Row named = NamedRow();
        named.Kind = RowKind.Delete;
        Assert.Equal("-D{b=hello, unknown=null}", Row.Project(named, ["b", "unknown"]).ToString());

        Assert.Throws<ArgumentException>(() => Row.Project(row, ["a"]));
        Assert.Throws<ArgumentException>(() => Row.Project(named, [0]));
        Assert.Throws<IndexOutOfRangeException>(() => Row.Project(row, [3]));
        var e = Assert.Throws<ArgumentException>(() => Row.Join(row, named));
        Assert.Equal("All rows must operate in position-based field mode.", e.Message);
        Assert.Throws<ArgumentException>(() => Row.Join(named));
    }

    [Fact]
    public void TestHashCodeEqualsJava()
    {
        // these hash codes are those of Java
        Assert.Equal(31, Row.WithPositions(0).GetHashCode() * 31);
        Assert.Equal(2017, Row.Of(new List<int> { 1, 2 }).GetHashCode());
        Assert.Equal(2017, Row.Of((object)new int?[] { 1, 2 }).GetHashCode());
        Assert.Equal(94, Row.Of(new int[] { 1 }).GetHashCode());
        Assert.Equal(94, Row.Of(new long[] { 1 }).GetHashCode());
        Assert.Equal(94, Row.Of((object)new object[] { 1 }).GetHashCode());
        Assert.Equal(62, Row.Of(0.0).GetHashCode());
        Assert.Equal(-2147483586, Row.Of(-0.0).GetHashCode());
        Assert.Equal(-2147483555, Row.Of(new double[] { -0.0 }).GetHashCode());
        Assert.Equal(2146959453, Row.Of(new double[] { double.NaN }).GetHashCode());
        Assert.Equal(125, Row.Of(Row.Of(1)).GetHashCode());
        Assert.Equal(218, Row.Of(Row.OfKind(RowKind.Delete, 1)).GetHashCode());
        Assert.Equal(
            89253285,
            Row.Of(
                    "a", 1, 2.5, (sbyte)-3, new byte[] { 255, 2 }, 'c', 5L, 1f, true, null,
                    new string?[] { "x", null }, new int[]?[] { [1], null },
                    new List<string?> { "p", null }, new Dictionary<string, int> { ["k"] = 7 },
                    new HashSet<int> { 3 })
                .GetHashCode());

        Assert.Equal(223, Row.Of(new Dictionary<string, byte[]> { ["a"] = [1] }).GetHashCode());
        Assert.Equal(160, Row.Of(new Dictionary<string, int?> { ["a"] = null }).GetHashCode());
        Row named = Row.WithNames();
        named["a"] = new byte[] { 1 };
        Assert.Equal(223 - 31, named.GetHashCode());
        named["a"] = null;
        Assert.Equal(160 - 31, named.GetHashCode());
    }

    [Fact]
    public void TestEqualityOfNestedValues()
    {
        AssertNotEqual(Row.Of(0.0), Row.Of(-0.0));
        AssertEqual(Row.Of(double.NaN), Row.Of(double.NaN));
        AssertEqual(Row.Of(new double[] { double.NaN }), Row.Of(new double[] { double.NaN }));
        AssertNotEqual(Row.Of(new double[] { 0.0 }), Row.Of(new double[] { -0.0 }));

        // the element types of arrays count, those of lists and dictionaries do not
        Assert.False(Row.Of(new int[] { 1 }).Equals(Row.Of(new long[] { 1 })));
        Assert.False(Row.Of(new int[] { 1 }).Equals(Row.Of(new int?[] { 1 })));
        Assert.False(Row.Of(new int?[] { 1 }).Equals(Row.Of(new List<int> { 1 })));
        Assert.False(Row.Of(new List<int> { 1 }).Equals(Row.Of(new int?[] { 1 })));
        AssertEqual(Row.Of(new List<int> { 1 }), Row.Of(new List<int?> { 1 }));
        AssertEqual(
            Row.Of(new Dictionary<string, object> { ["a"] = 1, ["b"] = new[] { 2 } }),
            Row.Of(new SortedList<string, object> { ["b"] = new[] { 2 }, ["a"] = 1 }));
        AssertNotEqual(
            Row.Of(new Dictionary<string, int?> { ["a"] = null }),
            Row.Of(new Dictionary<string, int?> { ["b"] = null }));
        AssertNotEqual(
            Row.Of(new Dictionary<string, int?> { ["a"] = null }), Row.Of(new Dictionary<string, int?>()));
        AssertNotEqual(Row.Of(new List<int> { 1, 2 }), Row.Of(new List<int> { 2, 1 }));

        AssertEqual(Row.Of(new HashSet<int> { 1, 2 }), Row.Of(new HashSet<int> { 2, 1 }));
        AssertNotEqual(Row.Of(new HashSet<int> { 1 }), Row.Of(new HashSet<int> { 2 }));

        // it also implements IList
        AssertEqual(Row.Of(ImmutableSortedSet.Create(1, 2)), Row.Of(new HashSet<int> { 2, 1 }));
        AssertNotEqual(Row.Of(ImmutableSortedSet.Create(1, 2)), Row.Of(new List<int> { 1, 2 }));
    }

    [Fact]
    public void TestInvalidArguments()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => Row.WithPositions((RowKind)4, 1));
        Assert.Throws<ArgumentOutOfRangeException>(() => Row.WithNames((RowKind)(-1)));
        Row row = Row.Of(1);
        Assert.Throws<ArgumentOutOfRangeException>(() => row.Kind = (RowKind)4);
        Assert.Equal(RowKind.Insert, row.Kind);
        Assert.Throws<ArgumentNullException>(() => Row.Of(null!));
        Assert.Throws<ArgumentNullException>(() => Row.WithNames().SetField(null!, 1));
    }

    private static Dictionary<string, int> PositionByName() => new() { ["a"] = 0, ["b"] = 1, ["c"] = 2 };

    private static Row PositionedRow()
    {
        Row row = Row.WithPositions(5);
        row.SetField(0, 1);
        row.SetField(1, "hello");
        row.SetField(2, null);
        row.SetField(3, new Tuple2<int, string>(2, "hi"));
        row.SetField(4, "hello world");
        return row;
    }

    private static Row NamedRow()
    {
        Row row = Row.WithNames();
        row.SetField("a", 1);
        row.SetField("b", "hello");
        row.SetField("c", null);
        row.SetField("d", new Tuple2<int, string>(2, "hi"));
        row.SetField("e", "hello world");
        return row;
    }

    private static void AssertEqual(Row expected, Row actual)
    {
        Assert.True(expected.Equals(actual), $"{expected} should equal {actual}");
        Assert.True(actual.Equals(expected), $"{actual} should equal {expected}");
        Assert.Equal(expected.GetHashCode(), actual.GetHashCode());
    }

    private static void AssertNotEqual(Row expected, Row actual)
    {
        Assert.False(expected.Equals(actual), $"{expected} should not equal {actual}");
        Assert.False(actual.Equals(expected), $"{actual} should not equal {expected}");
        Assert.NotEqual(expected.GetHashCode(), actual.GetHashCode());
    }
}
