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
using FlinkNet.Api.Common.Serialization;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Api.Tuples;
using FlinkNet.Api.TypeUtils;
using FlinkNet.Api.TypeUtils.Runtime;
using FlinkNet.Core.Memory;
using FlinkNet.Tests.Api.Common.TypeUtils;
using FlinkNet.Types;
using Xunit;
using static FlinkNet.Tests.Api.Common.TypeUtils.ComparatorTestUtils;
using static FlinkNet.Tests.Api.Common.TypeUtils.SerializerTestUtils;
using static FlinkNet.Tests.Api.TypeUtils.Runtime.RowSerializerWithComplexTypesTest;

namespace FlinkNet.Tests.Api.TypeUtils.Runtime;

using Types = FlinkNet.Api.Common.TypeInfo.Types;

/// <summary>Tests <see cref="RowComparator"/>.</summary>
public class RowComparatorTest : ComparatorTestBase<Row>
{
    private static readonly ExecutionConfig Config = new();

    private static readonly RowTypeInfo TypeInfo = new(
        BasicTypeInfo.IntTypeInfo,
        BasicTypeInfo.DoubleTypeInfo,
        BasicTypeInfo.StringTypeInfo,
        new TupleTypeInfo<Tuple3<int, bool, short>>(
            BasicTypeInfo.IntTypeInfo, BasicTypeInfo.BooleanTypeInfo, BasicTypeInfo.ShortTypeInfo),
        TypeExtractor.CreateTypeInfo<MyPojo>());

    protected override TypeComparator<Row> CreateComparator(bool ascending) =>
        TypeInfo.CreateComparator(
            [0, 1, 2, 3, 4, 5, 6],
            [ascending, ascending, ascending, ascending, ascending, ascending, ascending],
            0,
            Config);

    protected override TypeSerializer<Row> CreateSerializer() =>
        TypeInfo.CreateSerializer(Config.SerializerConfig);

    /// <summary>The name of a POJO is null in the test of the serializer. Java's test leaves this out,
    /// because its comparator of POJOs does not support null.</summary>
    protected override Row[] GetSortedTestData()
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
            Row.OfKind(Delete, 1, 1.0, "b", Tuple(2, true, 3), new MyPojo { Name = "" }),
            Row.OfKind(Delete, 1, 1.0, "b", Tuple(2, true, 3), new MyPojo { Name = "Test1" }),
            Row.OfKind(Delete, 1, 1.0, "b", Tuple(2, true, 3), new MyPojo { Name = "Test2" }),
        ];
    }

    protected override bool SupportsNullKeys => true;
}

/// <summary>Tests <see cref="RowComparator"/> for wide rows.</summary>
public class RowComparatorWithManyFieldsTest : ComparatorTestBase<Row>
{
    private const int NumberOfFields = 10;

    private static readonly RowTypeInfo TypeInfo =
        new(Enumerable.Repeat(BasicTypeInfo.StringTypeInfo, NumberOfFields).ToArray<TypeInformation>());

    protected override TypeComparator<Row> CreateComparator(bool ascending) =>
        TypeInfo.CreateComparator([0], [ascending], 0, new ExecutionConfig());

    protected override TypeSerializer<Row> CreateSerializer() =>
        TypeInfo.CreateSerializer(new SerializerConfigImpl());

    protected override Row[] GetSortedTestData() =>
    [
        Row.Of(null, "b0", "c0", "d0", "e0", "f0", "g0", "h0", "i0", "j0"),
        Row.Of("a1", "b1", "c1", "d1", "e1", "f1", "g1", "h1", "i1", "j1"),
        Row.Of("a2", "b2", "c2", "d2", "e2", "f2", "g2", "h2", "i2", "j2"),
        Row.Of("a3", "b3", "c3", "d3", "e3", "f3", "g3", "h3", "i3", "j3"),
    ];

    protected override bool SupportsNullKeys => true;
}

/// <summary>What the Java tests of the <see cref="RowComparator"/> leave out. The expected hashes and
/// normalized keys come from Flink's own class.</summary>
public class RowComparatorKeysTest
{
    private static readonly RowTypeInfo Flat = new(Types.Int, Types.String, Types.Long);

    /// <summary>Has the flat fields 0 (string), 1 (int), 2 (short) and 3 (decimal).</summary>
    private static readonly RowTypeInfo Nested =
        new(Types.String, Types.Int, Types.Row(Types.Short, Types.BigDec));

    private static TypeComparator<Row> CreateComparator(
        RowTypeInfo typeInfo, params (int Position, bool Ascending)[] keys) =>
        typeInfo.CreateComparator(
            Array.ConvertAll(keys, key => key.Position),
            Array.ConvertAll(keys, key => key.Ascending),
            0,
            new ExecutionConfig());

    [Fact]
    public void TestHash()
    {
        TypeComparator<Row> comparator =
            CreateComparator(Nested, (0, true), (1, false), (2, true), (3, true));
        Assert.Equal(84049527, comparator.Hash(Row.Of("a", 5, Row.Of((short)1, 1.5m))));
        Assert.Equal(84048948, comparator.Hash(Row.Of("a", 5, null)));
        Assert.Equal(0, comparator.Hash(Row.Of(null, null, null)));
        // the kind does not count
        Assert.Equal(84048948, comparator.Hash(Row.OfKind(RowKind.Delete, "a", 5, null)));

        comparator = CreateComparator(Flat, (0, true), (2, true));
        Assert.Equal(396, comparator.Hash(Row.Of(5, "x", 1L)));
        Assert.Equal(1, comparator.Hash(Row.Of(null, "x", 1L)));
    }

    [Fact]
    public void TestNormalizedKeys()
    {
        TypeComparator<Row> comparator = CreateComparator(Flat, (0, true));
        AssertNormalizedKeyProperties(comparator, length: 5);
        Assert.False(comparator.SupportsSerializationWithKeyNormalization);
        Assert.Equal("0180000005", GetNormalizedKey(comparator, Row.Of(5, "x", 1L), 5));
        Assert.Equal("0000000000", GetNormalizedKey(comparator, Row.Of(null, "x", 1L), 5));
        Assert.Equal("017FFFFFFF", GetNormalizedKey(comparator, Row.Of(-1, null, 1L), 5));
        Assert.Equal("018000", GetNormalizedKey(comparator, Row.Of(5, "x", 1L), 3));
        Assert.Equal("000000", GetNormalizedKey(comparator, Row.Of(null, "x", 1L), 3));

        comparator = CreateComparator(Flat, (0, true), (2, true));
        AssertNormalizedKeyProperties(comparator, length: 14);
        Assert.Equal(
            "0180000005018000000000000001", GetNormalizedKey(comparator, Row.Of(5, "x", 1L), 14));
        Assert.Equal(
            "0000000000018000000000000001", GetNormalizedKey(comparator, Row.Of(null, "x", 1L), 14));
        Assert.Equal(new string('0', 28), GetNormalizedKey(comparator, Row.Of(null, "x", null), 14));
        Assert.Equal("018000000501", GetNormalizedKey(comparator, Row.Of(5, "x", 1L), 6));

        comparator = CreateComparator(Flat, (1, true), (0, true));
        AssertNormalizedKeyProperties(comparator, length: int.MaxValue, isPrefixOnly: true);
        Assert.Equal("0178000000000000", GetNormalizedKey(comparator, Row.Of(5, "x", 1L), 8));
        Assert.Equal("0000000000000000", GetNormalizedKey(comparator, Row.Of(5, null, 1L), 8));

        // a key with another order is not a part of the normalized key
        comparator = CreateComparator(Flat, (0, true), (2, false));
        AssertNormalizedKeyProperties(comparator, length: 5, isPrefixOnly: true);
        comparator = CreateComparator(Flat, (0, false));
        Assert.True(comparator.InvertNormalizedKey);
        Assert.Equal("0180000005", GetNormalizedKey(comparator, Row.Of(5, "x", 1L), 5));
    }

    [Fact]
    public void TestNullIsSmallest()
    {
        Row one = Row.Of(1, "", 1L);
        Row none = Row.Of(null, "", 1L);
        foreach (bool ascending in new[] { true, false })
        {
            int smaller = ascending ? -1 : 1;
            TypeComparator<Row> comparator = CreateComparator(Flat, (0, ascending));
            Assert.Equal(smaller, comparator.Compare(none, one));
            Assert.Equal(-smaller, comparator.Compare(one, none));
            Assert.Equal(0, comparator.Compare(none, Row.Of(null, "a", null)));

            // the reference of the argument comes first, so the result is the other way round
            TypeComparator<Row> other = comparator.Duplicate();
            comparator.SetReference(one);
            other.SetReference(none);
            Assert.Equal(smaller, comparator.CompareToReference(other));
            Assert.Equal(-smaller, other.CompareToReference(comparator));
            Assert.True(other.EqualToReference(none));
            Assert.False(other.EqualToReference(one));
            Assert.False(comparator.EqualToReference(none));

            // the null is forgotten
            other.SetReference(Row.Of(2, "", 1L));
            Assert.False(other.EqualToReference(none));
            Assert.Equal(-smaller, comparator.CompareToReference(other));
        }
    }

    [Fact]
    public void TestCompareNested()
    {
        TypeComparator<Row> comparator =
            CreateComparator(Nested, (0, true), (1, false), (2, true), (3, false));

        Assert.Equal(0, comparator.Compare(NestedRow(1, 2m), NestedRow(1, 2m)));
        Assert.True(comparator.Compare(NestedRow(1, 2m), NestedRow(1, 3m)) > 0);
        Assert.True(comparator.Compare(NestedRow(1, 2m), NestedRow(2, 1m)) < 0);
        Assert.True(comparator.Compare(NestedRow(null, 2m), NestedRow(1, 2m)) < 0);
        Assert.True(comparator.Compare(NestedRow(1, null), NestedRow(1, 2m)) > 0);
        // a row whose fields are null is not null
        Assert.True(comparator.Compare(Row.Of("a", 1, null), NestedRow(null, null)) < 0);
        Assert.True(comparator.Compare(Row.Of("a", 2, null), NestedRow(null, null)) < 0);
        Assert.True(comparator.Compare(Row.Of("a", null, null), NestedRow(null, null)) > 0);

        static Row NestedRow(short? f0, decimal? f1) => Row.Of("a", 1, Row.Of(f0, f1));
    }

    [Fact]
    public void TestCompareSerialized()
    {
        TypeSerializer<Row> serializer = Nested.CreateSerializer(new SerializerConfigImpl());
        TypeComparator<Row> comparator = CreateComparator(Nested, (1, true));

        // the fields after the keys do not have to be read
        Row[] sorted = [Row.Of("b", null, null), Row.Of(null, 1, Row.Of((short)1, 1m)), Row.Of("a", 2, null)];
        for (int i = 0; i < sorted.Length; i++)
        {
            for (int j = 0; j < sorted.Length; j++)
            {
                int result = comparator.CompareSerialized(
                    new DataInputDeserializer(Write(serializer, sorted[i])),
                    new DataInputDeserializer(Write(serializer, sorted[j])));
                Assert.Equal(i.CompareTo(j), Math.Sign(result));
            }
        }
    }

    [Fact]
    public void TestExtractKeys()
    {
        TypeComparator<Row> comparator =
            CreateComparator(Nested, (0, true), (1, false), (2, true), (3, true));
        object?[] keys = [null, null, null, "x", "x", null];

        Assert.Equal(4, comparator.ExtractKeys(Row.Of("a", 5, null), keys, 1));
        Assert.Equal([null, "a", 5, null, null, null], keys);
        Assert.Equal(4, comparator.ExtractKeys(Row.Of(null, 5, Row.Of((short)1, 2m)), keys, 0));
        Assert.Equal([null, 5, (short)1, 2m, null, null], keys);

        // each of the flat comparators can compare keys that are null
        TypeComparator[] flat = comparator.GetFlatComparators();
        Assert.Equal(
            [
                typeof(NullAwareComparator<string>),
                typeof(NullAwareComparator<int>),
                typeof(NullAwareComparator<short>),
                typeof(NullAwareComparator<decimal>),
            ],
            flat.Select(keyComparator => keyComparator.GetType()));
        Assert.Equal(-1, ((TypeComparator<object?>)flat[0]).Compare(null, "a"));
        Assert.Equal(1, ((TypeComparator<object?>)flat[1]).Compare(null, 5));
        Assert.Equal(-1, ((TypeComparator<object?>)flat[2]).Compare(null, (short)5));
    }

    [Fact]
    public void TestDuplicateIsIndependent()
    {
        TypeComparator<Row> comparator = CreateComparator(Flat, (0, true), (1, true));
        comparator.SetReference(Row.Of(1, "a", null));
        TypeComparator<Row> duplicate = comparator.Duplicate();
        duplicate.SetReference(Row.Of(null, "b", null));

        Assert.True(comparator.EqualToReference(Row.Of(1, "a", 5L)));
        Assert.True(duplicate.EqualToReference(Row.Of(null, "b", 5L)));

        // another thread can use the duplicate, so it must not use the stateful serializers of the original
        var serializer = new RecordingSerializer<IntValue>((value, number) => value.SetValue(number));
        duplicate =
            new RowComparator(1, [0], [new IntValueComparator(true)], [serializer], [true]).Duplicate();
        Assert.True(duplicate.CompareSerialized(Input(1), Input(2)) < 0);
        Assert.Empty(serializer.Calls);

        static IDataInputView Input(byte value) => new DataInputDeserializer([0, 0, 0, 0, value]);
    }

    [Fact]
    public void TestInvalidRows()
    {
        TypeComparator<Row> comparator = CreateComparator(Flat, (2, true));
        Assert.Throws<KeyFieldOutOfBoundsException>(() => comparator.Hash(Row.Of(1)));
        Assert.Throws<ArgumentNullException>(() => comparator.Hash(null!));
        // a comparator does not know the names of the fields
        Assert.Throws<ArgumentException>(() => comparator.Hash(Row.WithNames()));

        var e = Assert.Throws<ArgumentException>(
            () => new RowComparator(1, [0], [new IntComparator(true)], [IntSerializer.Instance], []));
        Assert.Equal(
            "The number of key positions (1) and orders (0) does not match the number of comparators (1).",
            e.Message);
        Assert.Throws<ArgumentException>(
            () => new RowComparator(1, [0, 0], [new IntComparator(true)], [IntSerializer.Instance], [true]));
    }
}
