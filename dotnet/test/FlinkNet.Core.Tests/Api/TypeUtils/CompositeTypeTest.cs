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
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Tuples;
using FlinkNet.Api.TypeUtils;
using FlinkNet.Core.Memory;
using Xunit;

namespace FlinkNet.Tests.Api.TypeUtils;

/// <summary>Test for <see cref="CompositeType{T}"/>.</summary>
public class CompositeTypeTest
{
    private readonly ExecutionConfig _config = new();

    private readonly TupleTypeInfo<Tuple4<int, int, int, int>> _tupleTypeInfo =
        new(
            BasicTypeInfo.IntTypeInfo,
            BasicTypeInfo.IntTypeInfo,
            BasicTypeInfo.IntTypeInfo,
            BasicTypeInfo.IntTypeInfo);

    private static readonly TupleTypeInfo<Tuple3<int, string, long>> InNestedTuple1 =
        new(BasicTypeInfo.IntTypeInfo, BasicTypeInfo.StringTypeInfo, BasicTypeInfo.LongTypeInfo);

    private static readonly TupleTypeInfo<Tuple2<double, double>> InNestedTuple2 =
        new(BasicTypeInfo.DoubleTypeInfo, BasicTypeInfo.DoubleTypeInfo);

    private readonly TupleTypeInfo<Tuple4<int, Tuple3<int, string, long>, int, Tuple2<double, double>>>
        _nestedTypeInfo =
            new(BasicTypeInfo.IntTypeInfo, InNestedTuple1, BasicTypeInfo.IntTypeInfo, InNestedTuple2);

    private static readonly TupleTypeInfo<Tuple2<int, Tuple2<int, int>>> InNestedTuple3 =
        new(
            BasicTypeInfo.IntTypeInfo,
            new TupleTypeInfo<Tuple2<int, int>>(BasicTypeInfo.IntTypeInfo, BasicTypeInfo.IntTypeInfo));

    private readonly TupleTypeInfo<Tuple3<int, Tuple2<int, Tuple2<int, int>>, int>>
        _deepNestedTupleTypeInfo =
            new(BasicTypeInfo.IntTypeInfo, InNestedTuple3, BasicTypeInfo.IntTypeInfo);

    private static readonly PojoTypeInfo<MyPojo> MyPojoTypeInfo =
        (PojoTypeInfo<MyPojo>)TypeInformation.Of<MyPojo>();

    private readonly TupleTypeInfo<Tuple2<int, MyPojo>> _pojoInTupleTypeInfo =
        new(BasicTypeInfo.IntTypeInfo, MyPojoTypeInfo);

    [Fact]
    public void TestGetFlatFields()
    {
        AssertPositions([0], _tupleTypeInfo.GetFlatFields("0"));
        AssertPositions([1], _tupleTypeInfo.GetFlatFields("1"));
        AssertPositions([2], _tupleTypeInfo.GetFlatFields("2"));
        AssertPositions([3], _tupleTypeInfo.GetFlatFields("3"));
        AssertPositions([0], _tupleTypeInfo.GetFlatFields("f0"));
        AssertPositions([1], _tupleTypeInfo.GetFlatFields("f1"));
        AssertPositions([2], _tupleTypeInfo.GetFlatFields("f2"));
        AssertPositions([3], _tupleTypeInfo.GetFlatFields("f3"));

        AssertPositions([0], _nestedTypeInfo.GetFlatFields("0"));
        AssertPositions([1], _nestedTypeInfo.GetFlatFields("1.0"));
        AssertPositions([2], _nestedTypeInfo.GetFlatFields("1.1"));
        AssertPositions([3], _nestedTypeInfo.GetFlatFields("1.2"));
        AssertPositions([4], _nestedTypeInfo.GetFlatFields("2"));
        AssertPositions([5], _nestedTypeInfo.GetFlatFields("3.0"));
        AssertPositions([6], _nestedTypeInfo.GetFlatFields("3.1"));
        AssertPositions([4], _nestedTypeInfo.GetFlatFields("f2"));
        AssertPositions([5], _nestedTypeInfo.GetFlatFields("f3.f0"));
        AssertPositions([1, 2, 3], _nestedTypeInfo.GetFlatFields("1"));
        AssertPositions([1, 2, 3], _nestedTypeInfo.GetFlatFields("1.*"));
        AssertPositions([5, 6], _nestedTypeInfo.GetFlatFields("3"));
        AssertPositions([1, 2, 3], _nestedTypeInfo.GetFlatFields("f1"));
        AssertPositions([5, 6], _nestedTypeInfo.GetFlatFields("f3"));
        Assert.Equal(BasicTypeInfo.IntTypeInfo, _nestedTypeInfo.GetFlatFields("0")[0].Type);
        Assert.Equal(BasicTypeInfo.StringTypeInfo, _nestedTypeInfo.GetFlatFields("1.1")[0].Type);
        Assert.Equal(BasicTypeInfo.LongTypeInfo, _nestedTypeInfo.GetFlatFields("1")[2].Type);
        Assert.Equal(BasicTypeInfo.DoubleTypeInfo, _nestedTypeInfo.GetFlatFields("3")[1].Type);

        AssertPositions([1, 2, 3], _deepNestedTupleTypeInfo.GetFlatFields("1"));
        AssertPositions([0, 1, 2, 3, 4], _deepNestedTupleTypeInfo.GetFlatFields("*"));
        // Scala's wildcard
        AssertPositions([0, 1, 2, 3, 4], _deepNestedTupleTypeInfo.GetFlatFields("_"));
        AssertPositions([2, 3], _deepNestedTupleTypeInfo.GetFlatFields("f1.f1._"));

        AssertPositions([0], MyPojoTypeInfo.GetFlatFields("A"));
        AssertPositions([1], MyPojoTypeInfo.GetFlatFields("B"));
        AssertPositions([0, 1], MyPojoTypeInfo.GetFlatFields("*"));

        AssertPositions([1], _pojoInTupleTypeInfo.GetFlatFields("f1.A"));
        AssertPositions([2], _pojoInTupleTypeInfo.GetFlatFields("1.B"));
        AssertPositions([1, 2], _pojoInTupleTypeInfo.GetFlatFields("1"));
        AssertPositions([1, 2], _pojoInTupleTypeInfo.GetFlatFields("1.*"));
        AssertPositions([1, 2], _pojoInTupleTypeInfo.GetFlatFields("f1"));
        AssertPositions([1, 2], _pojoInTupleTypeInfo.GetFlatFields("f1.*"));
        AssertPositions([0, 1, 2], _pojoInTupleTypeInfo.GetFlatFields("*"));

        static void AssertPositions(int[] expected, List<FlatFieldDescriptor> fields) =>
            Assert.Equal(expected, fields.Select(field => field.Position));
    }

    [Fact]
    public void TestGetFlatFieldsWithOffset()
    {
        var fields = new List<FlatFieldDescriptor> { new(0, BasicTypeInfo.IntTypeInfo) };
        _nestedTypeInfo.GetFlatFields("f3", 10, fields);
        Assert.Equal(
            [
                "FlatFieldDescriptor [position=0 typeInfo=Int32]",
                "FlatFieldDescriptor [position=15 typeInfo=Double]",
                "FlatFieldDescriptor [position=16 typeInfo=Double]",
            ],
            fields.Select(field => field.ToString()));
    }

    [Fact]
    public void TestFieldAtStringRef()
    {
        Assert.Equal(BasicTypeInfo.IntTypeInfo, _tupleTypeInfo.GetTypeAt("0"));
        Assert.Equal(BasicTypeInfo.IntTypeInfo, _tupleTypeInfo.GetTypeAt("2"));
        Assert.Equal(BasicTypeInfo.IntTypeInfo, _tupleTypeInfo.GetTypeAt("f1"));
        Assert.Equal(BasicTypeInfo.IntTypeInfo, _tupleTypeInfo.GetTypeAt("f3"));

        Assert.Equal(BasicTypeInfo.IntTypeInfo, _nestedTypeInfo.GetTypeAt("0"));
        Assert.Equal(BasicTypeInfo.IntTypeInfo, _nestedTypeInfo.GetTypeAt("1.0"));
        Assert.Equal(BasicTypeInfo.StringTypeInfo, _nestedTypeInfo.GetTypeAt("1.1"));
        Assert.Equal(BasicTypeInfo.LongTypeInfo, _nestedTypeInfo.GetTypeAt("1.2"));
        Assert.Equal(BasicTypeInfo.IntTypeInfo, _nestedTypeInfo.GetTypeAt("2"));
        Assert.Equal(BasicTypeInfo.DoubleTypeInfo, _nestedTypeInfo.GetTypeAt("3.0"));
        Assert.Equal(BasicTypeInfo.DoubleTypeInfo, _nestedTypeInfo.GetTypeAt("3.1"));
        Assert.Equal(BasicTypeInfo.IntTypeInfo, _nestedTypeInfo.GetTypeAt("f2"));
        Assert.Equal(BasicTypeInfo.DoubleTypeInfo, _nestedTypeInfo.GetTypeAt("f3.f0"));
        Assert.Equal(InNestedTuple1, _nestedTypeInfo.GetTypeAt("1"));
        Assert.Equal(InNestedTuple2, _nestedTypeInfo.GetTypeAt("3"));
        Assert.Equal(InNestedTuple1, _nestedTypeInfo.GetTypeAt("f1"));
        Assert.Equal(InNestedTuple2, _nestedTypeInfo.GetTypeAt("f3"));

        Assert.Equal(InNestedTuple3, _deepNestedTupleTypeInfo.GetTypeAt("1"));

        Assert.Equal(BasicTypeInfo.StringTypeInfo, MyPojoTypeInfo.GetTypeAt("A"));
        Assert.Equal(BasicTypeInfo.IntTypeInfo, MyPojoTypeInfo.GetTypeAt("B"));

        Assert.Equal(BasicTypeInfo.StringTypeInfo, _pojoInTupleTypeInfo.GetTypeAt("f1.A"));
        Assert.Equal(BasicTypeInfo.IntTypeInfo, _pojoInTupleTypeInfo.GetTypeAt("1.B"));
        Assert.Equal(MyPojoTypeInfo, _pojoInTupleTypeInfo.GetTypeAt("1"));
        Assert.Equal(MyPojoTypeInfo, _pojoInTupleTypeInfo.GetTypeAt("f1"));
    }

    [Fact]
    public void TestFieldAtPosition()
    {
        Assert.Equal(InNestedTuple1, _nestedTypeInfo.GetTypeAt(1));
        Assert.Throws<IndexOutOfRangeException>(() => _nestedTypeInfo.GetTypeAt(-1));
        Assert.Throws<IndexOutOfRangeException>(() => _nestedTypeInfo.GetTypeAt(4));
    }

    [Theory]
    [InlineData("")]
    [InlineData("F0")]
    [InlineData("g0")]
    [InlineData("-1")]
    [InlineData("f0.")]
    [InlineData(".f0")]
    [InlineData("f0\n")]
    [InlineData("f1.f0\n")]
    [InlineData("f1.\u2028")]
    [InlineData("\u0661")] // the digit 1 in Arabic
    [InlineData("**")]
    public void TestMalformedExpressions(string expression)
    {
        AssertInvalid(
            $"Invalid tuple field reference \"{expression}\".",
            () => _nestedTypeInfo.GetFlatFields(expression));
        AssertInvalid(
            $"Invalid format of tuple field expression \"{expression}\".",
            () => _nestedTypeInfo.GetTypeAt(expression));
    }

    [Fact]
    public void TestInvalidExpressions()
    {
        AssertInvalidInBoth(
            "Tuple field expression \"f3\" out of bounds of Tuple3<Int32, String, Int64>.", "f1.f3");
        AssertInvalidInBoth(
            "Tuple field expression \"99999999999\" out of bounds of Tuple3<Int32, String, Int64>.",
            "1.99999999999");
        AssertInvalidInBoth(
            "Nested field expression \"f1.f2\" not possible on atomic type Int32.", "f0.f1.f2");
        AssertInvalidInBoth("Nested field expression \"*\" not possible on atomic type Int32.", "f0.*");

        AssertInvalid(
            "Wildcard expressions are not allowed here.", () => _nestedTypeInfo.GetTypeAt("*"));
        AssertInvalid(
            "Wildcard expressions are not allowed here.", () => _nestedTypeInfo.GetTypeAt("f1._"));

        void AssertInvalidInBoth(string message, string expression)
        {
            AssertInvalid(message, () => _nestedTypeInfo.GetFlatFields(expression));
            AssertInvalid(message, () => _nestedTypeInfo.GetTypeAt(expression));
        }
    }

    private static void AssertInvalid(string message, Func<object> action) =>
        Assert.Equal(message, Assert.Throws<InvalidFieldReferenceException>(action).Message);

    [Fact]
    public void TestFlatFieldIsNotComposite()
    {
        var e = Assert.Throws<ArgumentException>(() => new FlatFieldDescriptor(0, InNestedTuple1));
        Assert.Equal("A flattened field can not be a composite type", e.Message);
    }

    /// <summary>A caller that does not know the type of a field can still use it as a composite
    /// type.</summary>
    [Fact]
    public void TestUntypedCompositeType()
    {
        var composite = (ICompositeType)_nestedTypeInfo.GetTypeAt(1);
        Assert.Equal(new[] { "f0", "f1", "f2" }, composite.GetFieldNames());
        Assert.Equal(BasicTypeInfo.StringTypeInfo, composite.GetTypeAt("f1"));

        var comparator = (TypeComparator<Tuple3<int, string, long>>)composite.CreateComparator(
            [1], [false], 0, _config);
        Assert.True(comparator.Compare(new(1, "a", 1), new(1, "b", 1)) > 0);
    }

    /// <summary>The key fields are the logical ones, so those of nested tuples count.</summary>
    [Fact]
    public void TestCreateComparator()
    {
        Tuple4<int, Tuple3<int, string, long>, int, Tuple2<double, double>> Record(
            int first, string second, double last) =>
            new(first, new(0, second, 0), 0, new(0, last));

        TypeComparator<Tuple4<int, Tuple3<int, string, long>, int, Tuple2<double, double>>> comparator =
            _nestedTypeInfo.CreateComparator([2, 6, 0], [true, false, true], 0, _config);

        // f1.f1 decides first, f3.f1 is descending
        Assert.True(comparator.Compare(Record(9, "a", 1), Record(1, "b", 2)) < 0);
        Assert.True(comparator.Compare(Record(9, "a", 1), Record(1, "a", 2)) > 0);
        Assert.True(comparator.Compare(Record(9, "a", 1), Record(1, "a", 1)) > 0);
        Assert.Equal(0, comparator.Compare(Record(1, "a", 1), Record(1, "a", 1)));

        object?[] keys = new object?[3];
        Assert.Equal(3, comparator.ExtractKeys(Record(9, "a", 1), keys, 0));
        Assert.Equal<object?>(["a", 1.0, 9], keys);

        // f2, after the tuple with a nested tuple
        TypeComparator<Tuple3<int, Tuple2<int, Tuple2<int, int>>, int>> lastField =
            _deepNestedTupleTypeInfo.CreateComparator([4], [true], 0, _config);
        Assert.True(lastField.Compare(new(5, new(5, new(5, 5)), 1), new(1, new(1, new(1, 1)), 2)) < 0);

        // the positions of the fields can start at an offset
        TypeComparator<Tuple4<int, int, int, int>> withOffset =
            _tupleTypeInfo.CreateComparator([12], [true], 10, _config);
        Assert.True(withOffset.Compare(new(5, 5, 1, 5), new(1, 1, 2, 1)) < 0);
    }

    /// <summary>To compare serialized tuples, a comparator has to read all fields up to the last one
    /// that is a key.</summary>
    [Fact]
    public void TestCompareSerialized()
    {
        TypeComparator<Tuple3<int, string, long>> comparator =
            InNestedTuple1.CreateComparator([2, 0], [true, true], 0, _config);

        Assert.True(comparator.CompareSerialized(Serialize(9, "a", 1), Serialize(1, "b", 2)) < 0);
        Assert.True(comparator.CompareSerialized(Serialize(9, "a", 1), Serialize(1, "b", 1)) > 0);
        Assert.Equal(0, comparator.CompareSerialized(Serialize(9, "a", 1), Serialize(9, "b", 1)));

        IDataInputView Serialize(int first, string second, long third)
        {
            var output = new DataOutputSerializer(16);
            InNestedTuple1.CreateSerializer(_config.SerializerConfig)
                .Serialize(new(first, second, third), output);
            return new DataInputDeserializer(output.GetCopyOfBuffer());
        }
    }

    [Fact]
    public void TestCreateComparatorForMissingFields()
    {
        AssertMissing(1, [0, 7]);
        AssertMissing(0, [-1]);
        var noKeys = Assert.Throws<InvalidOperationException>(
            () => _nestedTypeInfo.CreateComparator([], [], 0, _config));
        Assert.Equal(
            "No field comparators were defined for the TupleTypeComparatorBuilder.", noKeys.Message);

        void AssertMissing(int index, int[] keyFields)
        {
            var e = Assert.Throws<ArgumentException>(
                () => _nestedTypeInfo.CreateComparator(keyFields, [true, true], 0, _config));
            Assert.Equal(
                $"Could not add a comparator for the logical key field index {index}.", e.Message);
        }
    }

    [Fact]
    public void TestCreateComparatorForTupleWithPojo()
    {
        var info = new TupleTypeInfo<Tuple3<int, MyPojo, string>>(
            BasicTypeInfo.IntTypeInfo, MyPojoTypeInfo, BasicTypeInfo.StringTypeInfo);
        TypeSerializer<Tuple3<int, MyPojo, string>> serializer =
            info.CreateSerializer(_config.SerializerConfig);
        var first = new Tuple3<int, MyPojo, string>(2, new MyPojo { A = "y", B = 5 }, "a");
        var second = new Tuple3<int, MyPojo, string>(1, new MyPojo { A = "z", B = 4 }, "b");

        // the fields of the POJO take the positions 1 and 2
        AssertOrder(1, 0);
        AssertOrder(-1, 1);
        AssertOrder(1, 2);
        AssertOrder(-1, 3);
        AssertOrder(-1, 1, 0);

        void AssertOrder(int expected, params int[] keys)
        {
            bool[] orders = Array.ConvertAll(keys, _ => true);
            TypeComparator<Tuple3<int, MyPojo, string>> comparator =
                info.CreateComparator(keys, orders, 0, _config);
            Assert.Equal(expected, Math.Sign(comparator.Compare(first, second)));
            Assert.Equal(
                expected, Math.Sign(comparator.CompareSerialized(Serialize(first), Serialize(second))));
        }

        IDataInputView Serialize(Tuple3<int, MyPojo, string> record)
        {
            var output = new DataOutputSerializer(16);
            serializer.Serialize(record, output);
            return new DataInputDeserializer(output.GetCopyOfBuffer());
        }
    }

    /// <summary>A nested tuple without fields has no logical field, so it is skipped.</summary>
    [Fact]
    public void TestCreateComparatorSkipsTuple0()
    {
        var info = new TupleTypeInfo<Tuple3<Tuple0, int, string>>(
            new TupleTypeInfo<Tuple0>(), BasicTypeInfo.IntTypeInfo, BasicTypeInfo.StringTypeInfo);
        TypeComparator<Tuple3<Tuple0, int, string>> comparator =
            info.CreateComparator([0], [true], 0, _config);
        Assert.True(
            comparator.Compare(new(Tuple0.Instance, 1, "b"), new(Tuple0.Instance, 2, "a")) < 0);
    }

    public class MyPojo
    {
        public string? A;
        public int B;
    }
}
