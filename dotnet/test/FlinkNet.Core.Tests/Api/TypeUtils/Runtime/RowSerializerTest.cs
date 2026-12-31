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
using FlinkNet.Api.Tuples;
using FlinkNet.Api.TypeUtils;
using FlinkNet.Api.TypeUtils.Runtime;
using FlinkNet.Tests.Api.Common.TypeUtils;
using FlinkNet.Types;
using Xunit;
using static FlinkNet.Tests.Api.Common.TypeUtils.SerializerTestUtils;

namespace FlinkNet.Tests.Api.TypeUtils.Runtime;

using Types = FlinkNet.Api.Common.TypeInfo.Types;

/// <summary>Test for the <see cref="RowSerializer"/> with rows in all field modes.</summary>
public class RowSerializerTest : SerializerTestBase<Row>
{
    private static readonly TypeInformation<Row> NamedRowType = Types.RowNamed(
        ["a", "b", "c", "d"], Types.Int, Types.String, Types.Double, Types.Boolean);

    private static readonly SerializerConfigImpl Config = new();

    protected override TypeSerializer<Row> CreateSerializer() => NamedRowType.CreateSerializer(Config);

    protected override int ExpectedLength => -1;

    protected override bool CanBeKey(Row datum) => datum.GetFieldNames(false) is null;

    protected override Row[] GetTestData()
    {
        Row positionedRow = Row.WithPositions(RowKind.UpdateBefore, 4);
        positionedRow.Kind = RowKind.UpdateBefore;
        positionedRow.SetField(0, 1);
        positionedRow.SetField(1, "a");
        positionedRow.SetField(2, null);
        positionedRow.SetField(3, false);

        Row namedRow = Row.WithNames(RowKind.UpdateBefore);
        namedRow.SetField("a", 1);
        namedRow.SetField("b", "a");
        namedRow.SetField("c", null);
        namedRow.SetField("d", false);

        Row sparseNamedRow = Row.WithNames(RowKind.UpdateBefore);
        sparseNamedRow.SetField("a", 1);
        sparseNamedRow.SetField("b", "a");
        sparseNamedRow.SetField("d", false); // "c" is missing

        Row namedPositionedRow = RowUtils.CreateRowWithNamedPositions(
            RowKind.UpdateBefore, new object?[4], new() { ["a"] = 0, ["b"] = 1, ["c"] = 2, ["d"] = 3 });
        namedPositionedRow.SetField("a", 1);
        namedPositionedRow.SetField(1, "a");
        namedPositionedRow.SetField(2, null);
        namedPositionedRow.SetField("d", false);

        return
        [
            positionedRow, namedRow, sparseNamedRow, namedPositionedRow, Row.WithNames(RowKind.UpdateBefore),
        ];
    }

    // --- not in the Java test ---

    [Fact]
    public void TestSerializedFormat()
    {
        // these bytes are those of Java
        TypeSerializer<Row> serializer = Types
            .Row(Types.String, Types.Int, Types.Row(Types.Short, Types.BigDec))
            .CreateSerializer(Config);
        Assert.Equal(
            [0b_0100_1000, 2, (byte)'a', 0, 0, 0, 5],
            Write(serializer, Row.OfKind(RowKind.UpdateAfter, "a", 5, null)));
        Assert.Equal([0], Write(Types.Row().CreateSerializer(Config), Row.WithPositions(0)));

        // the kind and the null fields do not fit into one byte any more
        TypeInformation[] fields = Enumerable.Repeat(BasicTypeInfo.ByteTypeInfo, 9).ToArray();
        Row row = Row.OfKind(
            RowKind.Delete, (sbyte)1, null, (sbyte)3, null, null, null, null, null, (sbyte)9);
        Assert.Equal(
            [0b_1101_0111, 0b_1100_0000, 1, 3, 9],
            Write(Types.Row(fields).CreateSerializer(Config), row));
    }

    [Fact]
    public void TestWithoutRowKind()
    {
        // these bytes are those of Java
        var serializer = new RowSerializer(
            [IntSerializer.Instance, IntSerializer.Instance], positionByName: null, supportsRowKind: false);
        byte[] data = Write(serializer, Row.OfKind(RowKind.Delete, 1, null));
        Assert.Equal([0b_0100_0000, 0, 0, 0, 1], data);

        Assert.Equal(Row.Of(1, null), Read(serializer, data));
        // in Java, a reused row keeps its kind
        Assert.Equal(Row.Of(1, null), Read(serializer, data, Row.OfKind(RowKind.Delete, 7, 8)));
        Assert.Equal(data, Copy(serializer, data));
    }

    [Theory]
    [InlineData(300)]
    [InlineData(254)]
    [InlineData(255)]
    public void TestManyFields(int numFields)
    {
        TypeSerializer<Row> serializer = Types
            .Row(Enumerable.Repeat(BasicTypeInfo.IntTypeInfo, numFields).ToArray<TypeInformation>())
            .CreateSerializer(Config);
        var row = new Row(RowKind.UpdateAfter, numFields);
        for (int i = 0; i < numFields; i += 3)
        {
            row[i] = i;
        }

        byte[] data = Write(serializer, row);
        Assert.Equal(row, Read(serializer, data));
        Assert.Equal(row, Read(serializer, data, serializer.CreateInstance()));
        Assert.Equal(data, Copy(serializer, data));
        Assert.Equal((2 + numFields + 7) / 8 + 4 * ((numFields + 2) / 3), data.Length);
    }

    [Fact]
    public void TestFieldNames()
    {
        TypeSerializer<Row> serializer = CreateSerializer();
        Row named = Row.WithNames(RowKind.Delete);
        named["d"] = true;
        named["a"] = 5;

        // a deserialized row can be used in both field modes
        Row row = Read(serializer, Write(serializer, named));
        Assert.Equal("-D[5, null, null, true]", row.ToString());
        Assert.Equal(["a", "b", "c", "d"], row.GetFieldNames(true)!);
        Assert.Equal(5, row["a"]);
        Assert.Equal(true, row[3]);
        Row empty = serializer.CreateInstance();
        Assert.Equal("+I[null, null, null, null]", empty.ToString());
        Assert.Equal(["a", "b", "c", "d"], empty.GetFieldNames(true)!);
        Assert.Equal(["a", "b", "c", "d"], serializer.Copy(Row.Of(1, "", 2.0, true)).GetFieldNames(true)!);

        // a copy stays in the name-based field mode
        Row copy = serializer.Copy(named);
        Assert.Equal("-D{d=true, a=5}", copy.ToString());
        Assert.Equal(["d", "a"], copy.GetFieldNames(false)!);

        named["x"] = null;
        foreach (Action action in
            new Action[] { () => Write(serializer, named), () => serializer.Copy(named) })
        {
            var e = Assert.Throws<ArgumentException>(action);
            Assert.Equal(
                "Unknown field name 'x' for mapping to a row position. Available names are: [a, b, c, d]",
                e.Message);
        }

        var withoutNames = new RowSerializer([IntSerializer.Instance]);
        Row a = Row.WithNames();
        a["a"] = 1;
        foreach (Action action in new Action[] { () => Write(withoutNames, a), () => withoutNames.Copy(a) })
        {
            var e = Assert.Throws<ArgumentException>(action);
            Assert.Equal("Serializer does not support named field positions.", e.Message);
        }
        // names do not matter for the equality of serializers
        Assert.Equal(new RowSerializer([IntSerializer.Instance], new() { ["a"] = 0 }), withoutNames);
    }

    [Fact]
    public void TestReuse()
    {
        TypeSerializer<Row> serializer = Types.Row(Types.Value<IntValue>(), Types.Value<StringValue>())
            .CreateSerializer(Config);
        Row from = Row.OfKind(RowKind.Delete, new IntValue(1), null);
        var reusedValue = new IntValue(5);
        Row reuse = Row.Of(reusedValue, new StringValue("a"));

        Assert.Same(reuse, serializer.Copy(from, reuse));
        Assert.Equal(from, reuse);
        Assert.Same(reusedValue, reuse[0]);

        reuse[1] = new StringValue("a");
        Assert.Same(reuse, Read(serializer, Write(serializer, Row.Of(new IntValue(2), null)), reuse));
        Assert.Equal(Row.Of(new IntValue(2), null), reuse);
        Assert.Same(reusedValue, reuse[0]);

        // null cannot be reused, neither can a value of another type
        reuse = Row.Of(null, 5);
        from = Row.Of(new IntValue(3), new StringValue("b"));
        Assert.Equal(from, Read(serializer, Write(serializer, from), reuse));
        Assert.NotSame(from[0], reuse[0]);
        reuse = Row.Of(null, 5);
        Assert.Equal(from, serializer.Copy(from, reuse));
        Assert.NotSame(from[1], reuse[1]);
    }

    /// <summary>In Java, the copy lacks the fields that are null, and is empty if the row is copied into
    /// itself.</summary>
    [Fact]
    public void TestReuseOfNamedRows()
    {
        TypeSerializer<Row> serializer = CreateSerializer();
        Row named = Row.WithNames();
        named["b"] = "x";
        named["a"] = null;

        foreach (Row? reuse in new[] { null, Row.WithNames(), named, serializer.CreateInstance() })
        {
            Row copy = serializer.Copy(named, reuse!);
            Assert.Equal("+I{b=x, a=null}", copy.ToString());
            Assert.NotSame(named, copy);
        }

        Row positioned = Row.Of(1, "a", null, null);
        foreach (Row? reuse in new[] { null, named })
        {
            Assert.Equal(positioned, serializer.Copy(positioned, reuse!));
            Assert.Equal(positioned, Read(serializer, Write(serializer, positioned), reuse!));
        }
        Assert.Equal("+I{b=x, a=null}", named.ToString());
    }

    [Fact]
    public void TestCopyIsDeep()
    {
        TypeSerializer<Row> serializer = Types.Row(Types.PrimitiveArray<byte>(), Types.Row(Types.Int))
            .CreateSerializer(Config);
        Row row = Row.Of(new byte[] { 1 }, Row.Of(1));

        Row copy = serializer.Copy(row);
        ((byte[])row[0]!)[0] = 2;
        ((Row)row[1]!)[0] = 2;

        Assert.Equal(Row.Of(new byte[] { 1 }, Row.Of(1)), copy);

        Row named = Row.WithNames();
        named["f1"] = Row.Of(1);
        copy = serializer.Copy(named);
        ((Row)named["f1"]!)[0] = 2;

        Assert.Equal("+I{f1=+I[1]}", copy.ToString());
    }

    [Fact]
    public void TestInvalidRows()
    {
        TypeSerializer<Row> serializer = Types.Row(Types.Int, Types.String).CreateSerializer(Config);

        AssertInvalid<ArgumentException>(
            "Row arity of record (1) does not match this serializer's field length (2).",
            () => Write(serializer, Row.Of(1)));
        AssertInvalid<ArgumentException>(
            "Row arity of from (3) does not match this serializer's field length (2).",
            () => serializer.Copy(Row.Of(1, 2, 3)));
        AssertInvalid<ArgumentException>(
            "Row arity of from (3) does not match this serializer's field length (2).",
            () => serializer.Copy(Row.Of(1, 2, 3), Row.Of(1, "")));
        AssertInvalid<ArgumentException>(
            "Row arity of reuse (1) does not match this serializer's field length (2).",
            () => serializer.Copy(Row.Of(1, ""), Row.Of(1)));
        AssertInvalid<ArgumentException>(
            "Row arity of reuse (1) does not match this serializer's field length (2).",
            () => Read(serializer, Write(serializer, Row.Of(1, "")), Row.Of(1)));

        foreach (Action action in new Action[]
            {
                () => Write(serializer, Row.Of(1, 2L)),
                () => serializer.Copy(Row.Of(1, 2L)),
                () => serializer.Copy(Row.Of(1, 2L), Row.Of(1, "")),
            })
        {
            AssertInvalid<InvalidCastException>(
                "The field at position 1 is of type System.Int64, but its serializer is for System.String.",
                action);
        }

        Assert.Throws<ArgumentNullException>(() => Write(serializer, null!));
        Assert.Throws<ArgumentNullException>(() => serializer.Copy(null!));
        Assert.Throws<ArgumentNullException>(() => serializer.Copy(null!, Row.Of(1, "")));

        static void AssertInvalid<TException>(string message, Action action)
            where TException : Exception =>
            Assert.Equal(message, Assert.Throws<TException>(action).Message);
    }

    [Fact]
    public void TestDuplicateOfStatefulFields()
    {
        var recording = new RecordingSerializer<IntValue>((value, number) => value.SetValue(number));
        var serializer = new RowSerializer(
            [IntSerializer.Instance, recording], new() { ["a"] = 0, ["b"] = 1 }, supportsRowKind: false);

        var duplicate = (RowSerializer)serializer.Duplicate();
        Assert.NotSame(serializer, duplicate);
        Assert.Equal(serializer, duplicate);
        byte[] data = [0, 0, 0, 0, 1, 0, 0, 0, 2];
        Row row = Read(duplicate, data);
        Assert.Equal(Row.Of(1, new IntValue(2)), row);
        Assert.Equal(["a", "b"], row.GetFieldNames(true)!);
        Assert.Empty(recording.Calls);

        TypeSerializer<Row> stateless = CreateSerializer();
        Assert.Same(stateless, stateless.Duplicate());
    }

    [Fact]
    public void TestEqualsAndHashCode()
    {
        var serializer = new RowSerializer([IntSerializer.Instance, StringSerializer.Instance]);
        var same = new RowSerializer([IntSerializer.Instance, StringSerializer.Instance]);
        Assert.Equal(serializer, same);
        Assert.Equal(serializer.GetHashCode(), same.GetHashCode());

        Assert.NotEqual(
            serializer, new RowSerializer([IntSerializer.Instance, StringSerializer.Instance], null, false));
        Assert.NotEqual(
            serializer, new RowSerializer([StringSerializer.Instance, IntSerializer.Instance]));
        Assert.NotEqual(serializer, new RowSerializer([IntSerializer.Instance]));
        Assert.False(serializer.Equals(IntSerializer.Instance));
    }
}

/// <summary>Test for the <see cref="RowSerializer"/> with many fields.</summary>
public class LargeRowSerializerTest : SerializerTestBase<Row>
{
    protected override TypeSerializer<Row> CreateSerializer() =>
        new RowTypeInfo(
                BasicTypeInfo.IntTypeInfo,
                BasicTypeInfo.IntTypeInfo,
                BasicTypeInfo.IntTypeInfo,
                BasicTypeInfo.IntTypeInfo,
                BasicTypeInfo.IntTypeInfo,
                BasicTypeInfo.IntTypeInfo,
                BasicTypeInfo.IntTypeInfo,
                BasicTypeInfo.IntTypeInfo,
                BasicTypeInfo.IntTypeInfo,
                BasicTypeInfo.IntTypeInfo,
                BasicTypeInfo.IntTypeInfo,
                BasicTypeInfo.IntTypeInfo,
                BasicTypeInfo.StringTypeInfo)
            .CreateSerializer(new SerializerConfigImpl());

    protected override int ExpectedLength => -1;

    protected override Row[] GetTestData()
    {
        var row = new Row(13);
        row.SetField(0, 2);
        row.SetField(12, "Test");
        return [row];
    }
}

/// <summary>Test for the <see cref="RowSerializer"/> with fields of complex types.</summary>
public class RowSerializerWithComplexTypesTest : SerializerTestBase<Row>
{
    protected override TypeSerializer<Row> CreateSerializer() =>
        new RowTypeInfo(
                BasicTypeInfo.IntTypeInfo,
                BasicTypeInfo.DoubleTypeInfo,
                BasicTypeInfo.StringTypeInfo,
                new TupleTypeInfo<Tuple3<int, bool, short>>(
                    BasicTypeInfo.IntTypeInfo, BasicTypeInfo.BooleanTypeInfo, BasicTypeInfo.ShortTypeInfo),
                TypeExtractor.CreateTypeInfo<MyPojo>())
            .CreateSerializer(new SerializerConfigImpl());

    protected override int ExpectedLength => -1;

    protected override Row[] GetTestData()
    {
        const RowKind Insert = RowKind.Insert;
        const RowKind UpdateAfter = RowKind.UpdateAfter;
        const RowKind Delete = RowKind.Delete;
        return
        [
            Row.OfKind(Insert, null, null, null, null, null),
            Row.OfKind(Insert, 0, null, null, null, null),
            Row.OfKind(Insert, 0, 0.0, null, null, null),
            Row.OfKind(Insert, 0, 0.0, "a", null, null),
            Row.OfKind(Insert, 1, 0.0, "a", null, null),
            Row.OfKind(Insert, 1, 1.0, "a", null, null),
            Row.OfKind(Insert, 1, 1.0, "b", null, null),
            Row.OfKind(UpdateAfter, 1, 1.0, "b", Tuple(1, false, 2), null),
            Row.OfKind(UpdateAfter, 1, 1.0, "b", Tuple(2, false, 2), null),
            Row.OfKind(UpdateAfter, 1, 1.0, "b", Tuple(2, true, 2), null),
            Row.OfKind(UpdateAfter, 1, 1.0, "b", Tuple(2, true, 3), null),
            Row.OfKind(Delete, 1, 1.0, "b", Tuple(2, true, 3), new MyPojo()),
            Row.OfKind(Delete, 1, 1.0, "b", Tuple(2, true, 3), new MyPojo { Name = "Test1" }),
            Row.OfKind(Delete, 1, 1.0, "b", Tuple(2, true, 3), new MyPojo { Name = "Test2" }),
        ];
    }

    internal static Tuple3<int, bool, short> Tuple(int f0, bool f1, short f2) => new(f0, f1, f2);

    /// <summary>A POJO that can be a key.</summary>
    public record MyPojo : IComparable<MyPojo>
    {
        public string? Name { get; set; }

        public int CompareTo(MyPojo? other) => string.CompareOrdinal(Name, other?.Name);
    }
}
