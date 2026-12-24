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

using FlinkNet.Api.Common.Operators;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Tuples;
using FlinkNet.Api.TypeUtils;
using FlinkNet.Tests.Api.TypeUtils;
using FlinkNet.Tests.Api.TypeUtils.Runtime;
using Xunit;
using static FlinkNet.Tests.Api.Common.Operators.SelectorFunctionKeysTest;
using InvalidProgramException = FlinkNet.Api.Common.InvalidProgramException;

namespace FlinkNet.Tests.Api.Common.Operators;

public class ExpressionKeysTest
{
    [Fact]
    public void TestBasicType() =>
        AssertPositions(new ExpressionKeys<long>("*", BasicTypeInfo.LongTypeInfo), 0);

    /// <summary>PORT NOTE: Java uses a <c>GenericTypeInfo</c> in this test and in the next one. Here, it is
    /// a custom value, which can also only be a key if it is comparable.</summary>
    [Fact]
    public void TestGenericNonKeyType() =>
        Assert.Throws<InvalidProgramException>(
            () => new ExpressionKeys<TupleTypeInfoTest.NotComparable>(
                "*", TypeInformation.Of<TupleTypeInfoTest.NotComparable>()));

    [Fact]
    public void TestKeyGenericType() =>
        AssertPositions(new ExpressionKeys<ValueID>("*", TypeInformation.Of<ValueID>()), 0);

    [Fact]
    public void TestTupleRangeCheck()
    {
        // valid indexes
        Keys.RangeCheckFields([1, 2, 3, 4], 4);

        // corner case tests
        Keys.RangeCheckFields([0], 0);

        Assert.Throws<IndexOutOfRangeException>(() => Keys.RangeCheckFields([5], 0));
    }

    [Fact]
    public void TestStandardTupleKeys()
    {
        var typeInfo = TypeInformation.Of<Tuple7<string, string, string, string, string, string, string>>();
        for (int i = 1; i < 8; i++)
        {
            int[] ints = Enumerable.Range(0, i).ToArray();
            // copy, just to make sure that the code is not cheating by changing the ints.
            AssertPositions(CreateKeys(typeInfo, [.. ints]), ints);

            Array.Reverse(ints);
            AssertPositions(CreateKeys(typeInfo, [.. ints]), ints);
        }
    }

    [Theory]
    [InlineData("f0.f1")] // nesting into unnested
    [InlineData("f11")]
    [InlineData("f-35")]
    [InlineData("f0.f33")]
    [InlineData("f1.f33")]
    public void TestInvalidTuple(string expression)
    {
        var typeInfo = TypeInformation.Of<Tuple3<string, Tuple3<string, string, string>, string>>();

        Assert.Throws<InvalidFieldReferenceException>(() => CreateKeys(typeInfo, expression));
    }

    [Fact]
    public void TestTupleNonKeyField()
    {
        // selected field is not a key type
        var typeInfo = TypeInformation.Of<Tuple3<string, long, TupleTypeInfoTest.NotComparable>>();

        Assert.Throws<InvalidProgramException>(
            () => new ExpressionKeys<Tuple3<string, long, TupleTypeInfoTest.NotComparable>>(2, typeInfo));
    }

    [Fact]
    public void TestTupleKeyExpansion()
    {
        var typeInfo = TypeInformation.Of<Tuple3<string, Tuple3<string, string, string>, string>>();

        AssertPositions(CreateKeys(typeInfo, 0), 0);
        AssertPositions(CreateKeys(typeInfo, 1), 1, 2, 3);
        AssertPositions(CreateKeys(typeInfo, 2), 4);
        AssertPositions(CreateKeys(typeInfo, 0, 1, 2), 0, 1, 2, 3, 4);
        AssertPositions(CreateKeysOfAllFields(typeInfo, null), 0, 1, 2, 3, 4); // empty case
        AssertPositions(CreateKeys(typeInfo, "*"), 0, 1, 2, 3, 4);
        AssertPositions(CreateKeys(typeInfo, "_"), 0, 1, 2, 3, 4); // scala style "select all"
        AssertPositions(CreateKeys(typeInfo, "f2"), 4); // this was a bug
        AssertPositions(CreateKeys(typeInfo, "f0", "f1.f0", "f1.f1", "f1.f2", "f2"), 0, 1, 2, 3, 4);
        AssertPositions(CreateKeys(typeInfo, "f0", "f1.f0", "f1.f1", "f2"), 0, 1, 2, 4);
        AssertPositions(CreateKeys(typeInfo, "f2", "f0"), 4, 0);

        var complexTypeInfo = TypeInformation
            .Of<Tuple3<string, Tuple3<Tuple3<string, string, string>, string, string>, string>>();

        AssertPositions(CreateKeys(complexTypeInfo, 0), 0);
        AssertPositions(CreateKeys(complexTypeInfo, 0, 1, 2), 0, 1, 2, 3, 4, 5, 6);
        AssertPositions(CreateKeys(complexTypeInfo, "*"), 0, 1, 2, 3, 4, 5, 6);
        AssertPositions(CreateKeys(complexTypeInfo, "_"), 0, 1, 2, 3, 4, 5, 6); // scala style select all
        AssertPositions(CreateKeys(complexTypeInfo, "f1.f0.*"), 1, 2, 3);
        AssertPositions(CreateKeys(complexTypeInfo, "f1.f0"), 1, 2, 3);
        AssertPositions(CreateKeys(complexTypeInfo, "f2"), 6);
    }

    [Fact]
    public void TestPojoKeys()
    {
        var ti = TypeInformation.Of<PojoWithMultiplePojos>();

        AssertPositions(CreateKeys(ti, "*"), 0, 1, 2, 3, 4);
        AssertPositions(CreateKeys(ti, "P1.*"), 1, 2);
        AssertPositions(CreateKeys(ti, "P2.*"), 3, 4);
        AssertPositions(CreateKeys(ti, "P1"), 1, 2);
        AssertPositions(CreateKeys(ti, "P2"), 3, 4);
        AssertPositions(CreateKeys(ti, "I0"), 0);
    }

    [Fact]
    public void TestTupleWithNestedPojo()
    {
        var ti = TypeInformation.Of<Tuple3<int, Pojo1, PojoWithMultiplePojos>>();

        AssertPositions(CreateKeys(ti, 0), 0);
        AssertPositions(CreateKeys(ti, 1), 1, 2);
        AssertPositions(CreateKeys(ti, 2), 3, 4, 5, 6, 7);
        AssertPositions(CreateKeysOfAllFields(ti, []), 0, 1, 2, 3, 4, 5, 6, 7);
        AssertPositions(CreateKeys(ti, "*"), 0, 1, 2, 3, 4, 5, 6, 7);
        AssertPositions(CreateKeys(ti, "f2.P1.*"), 4, 5);
    }

    [Fact]
    public void TestOriginalTypes()
    {
        var ti = TypeInformation.Of<Tuple3<int, Pojo1, PojoWithMultiplePojos>>();
        TypeInformation pojo1 = TypeInformation.Of<Pojo1>();
        TypeInformation pojo2 = TypeInformation.Of<Pojo2>();
        TypeInformation multiplePojos = TypeInformation.Of<PojoWithMultiplePojos>();

        AssertOriginalTypes(CreateKeys(ti, 0), BasicTypeInfo.IntTypeInfo);
        AssertOriginalTypes(CreateKeys(ti, 1), pojo1);
        AssertOriginalTypes(CreateKeys(ti, 2), multiplePojos);
        AssertOriginalTypes(CreateKeysOfAllFields(ti, []), BasicTypeInfo.IntTypeInfo, pojo1, multiplePojos);
        AssertOriginalTypes(CreateKeys(ti, "*"), ti);
        AssertOriginalTypes(CreateKeys(ti, "f1"), pojo1);
        AssertOriginalTypes(CreateKeys(ti, "f1.*"), pojo1);
        AssertOriginalTypes(CreateKeys(ti, "f2.*"), multiplePojos);
        AssertOriginalTypes(CreateKeys(ti, "f2.P2"), pojo2);
        AssertOriginalTypes(CreateKeys(ti, "f2.P2.*"), pojo2);
        AssertOriginalTypes(CreateKeys(ti, "f2.P2._"), pojo2);
    }

    [Fact]
    public void TestNonKeyPojoField() =>
        // selected field is not a key type
        Assert.Throws<InvalidProgramException>(
            () => CreateKeys(TypeInformation.Of<PojoWithNonKeyField>(), "B"));

    [Theory]
    [InlineData("Nonexistent")]
    [InlineData("Date.Abc")] // nesting into unnested
    public void TestInvalidPojo(string expression) =>
        Assert.Throws<InvalidFieldReferenceException>(
            () => CreateKeys(TypeInformation.Of<PojoTypeExtractionTest.ComplexNestedClass>(), expression));

    [Fact]
    public void TestAreCompatible1() =>
        AssertCompatible(
            CreateKeys(TypeInformation.Of<Pojo1>(), "A"), CreateKeys(TypeInformation.Of<Pojo1>(), "B"));

    [Fact]
    public void TestAreCompatible2() =>
        AssertCompatible(
            CreateKeys(TypeInformation.Of<Pojo1>(), "A"),
            CreateKeys(TypeInformation.Of<Tuple2<string, long>>(), 0));

    [Fact]
    public void TestAreCompatible3() =>
        AssertCompatible(
            CreateKeys(BasicTypeInfo.StringTypeInfo, "*"),
            CreateKeys(TypeInformation.Of<Tuple2<string, long>>(), 0));

    [Fact]
    public void TestAreCompatible4() =>
        AssertCompatible(
            CreateKeys(TypeInformation.Of<PojoWithMultiplePojos>(), "P1", "I0"),
            CreateKeys(TypeInformation.Of<Tuple3<string, long, int>>(), 0, 0, 2));

    [Fact]
    public void TestAreCompatible5() =>
        AssertCompatible(
            CreateKeys(TypeInformation.Of<PojoWithMultiplePojos>(), "P1.B", "P2.A2"),
            CreateKeys(TypeInformation.Of<Tuple2<string, string>>(), "*"));

    [Fact]
    public void TestAreCompatible6()
    {
        Keys ek1 = CreateKeys(TypeInformation.Of<Pojo1>(), "A");
        Keys ek2 = CreateKeys(TypeInformation.Of<Tuple2<string, long>>(), 1);

        var e = Assert.Throws<IncompatibleKeysException>(() => ek1.AreCompatible(ek2));
        Assert.Equal("String and Int64 are not compatible", e.Message);
    }

    [Fact]
    public void TestAreCompatible7()
    {
        Keys ek1 = CreateKeys(TypeInformation.Of<Pojo1>(), "A", "B");
        Keys ek2 = CreateKeys(TypeInformation.Of<Tuple2<string, long>>(), 0);

        const string message = "The number of specified keys is different.";
        Assert.Equal(message, Assert.Throws<IncompatibleKeysException>(() => ek1.AreCompatible(ek2)).Message);
        Assert.Equal(message, Assert.Throws<IncompatibleKeysException>(() => ek2.AreCompatible(ek1)).Message);
    }

    [Fact]
    public void TestAreCompatible8() =>
        AssertCompatible(
            CreateKeys(BasicTypeInfo.StringTypeInfo, "*"),
            new SelectorFunctionKeys<Pojo2, string>(
                new KeySelector1(), TypeInformation.Of<Pojo2>(), BasicTypeInfo.StringTypeInfo));

    [Fact]
    public void TestAreCompatible9() =>
        AssertCompatible(
            CreateKeys(TypeInformation.Of<Tuple3<string, long, int>>(), 2, 0),
            new SelectorFunctionKeys<PojoWithMultiplePojos, Tuple2<int, string>>(
                new KeySelector3(),
                TypeInformation.Of<PojoWithMultiplePojos>(),
                TypeInformation.Of<Tuple2<int, string>>()));

    [Fact]
    public void TestIncompatibleSecondKey()
    {
        Keys ek1 = CreateKeys(TypeInformation.Of<Tuple2<string, long>>(), 0, 1);
        Keys ek2 = CreateKeys(TypeInformation.Of<Tuple2<string, int>>(), 0, 1);

        var e = Assert.Throws<IncompatibleKeysException>(() => ek1.AreCompatible(ek2));
        Assert.Equal("Int64 and Int32 are not compatible", e.Message);
    }

    // ------------------------------------------------------------------------
    //  Expressions
    // ------------------------------------------------------------------------

    /// <summary>The type that was selected is the one before a wildcard. White space around an expression is
    /// ignored.</summary>
    [Theory]
    [InlineData("Id", typeof(int), 3)]
    [InlineData(" Id ", typeof(int), 3)]
    [InlineData("Count", typeof(int), 0)] // its type is int?
    [InlineData("Customer.Country", typeof(string), 2)]
    [InlineData("\tCustomer.Country\r\n", typeof(string), 2)]
    [InlineData("Customer", typeof(Customer), 1, 2)]
    [InlineData("Customer.*", typeof(Customer), 1, 2)]
    [InlineData("Customer._", typeof(Customer), 1, 2)]
    [InlineData("Position.f1", typeof(string), 5)]
    [InlineData("Position.1", typeof(string), 5)]
    [InlineData("Position", typeof(Tuple2<int, string>), 4, 5)]
    [InlineData("Position._", typeof(Tuple2<int, string>), 4, 5)]
    [InlineData("*", typeof(Order), 0, 1, 2, 3, 4, 5)]
    [InlineData(" _ ", typeof(Order), 0, 1, 2, 3, 4, 5)]
    public void TestExpressions(string expression, Type expectedType, params int[] expectedPositions)
    {
        var keys = new ExpressionKeys<Order>(expression, TypeInformation.Of<Order>());

        AssertPositions(keys, expectedPositions);
        AssertOriginalTypes(keys, TypeExtractor.CreateTypeInfo(expectedType));
        Assert.Equal(expectedPositions.Length, keys.NumberOfKeyFields);
        Assert.False(keys.IsEmpty);
    }

    [Theory]
    [InlineData("", "Invalid POJO field reference \"\".")]
    [InlineData("Customer . Age", "Invalid POJO field reference \"Customer . Age\".")]
    [InlineData("\u00A0Id", "Invalid POJO field reference \"\u00A0Id\".")]
    [InlineData("Customer.", "Invalid POJO field reference \"Customer.\".")]
    [InlineData("Customer*", "Invalid POJO field reference \"Customer*\".")]
    [InlineData("*.*", "Invalid POJO field reference \"*.*\".")]
    [InlineData("Position.F0", "Invalid tuple field reference \"F0\".")]
    [InlineData("Id.*", "Nested field expression \"*\" not possible on atomic type Int32.")]
    public void TestInvalidExpressions(string expression, string expectedMessage)
    {
        var e = Assert.Throws<InvalidFieldReferenceException>(
            () => CreateKeys(TypeInformation.Of<Order>(), expression));
        Assert.Equal(expectedMessage, e.Message);
    }

    /// <summary>PORT NOTE: in Java, the first field has the type of the second one, and the last one cannot
    /// be used as a key.</summary>
    [Fact]
    public void TestNamesWithUnderscore()
    {
        var typeInfo = TypeInformation.Of<PojoWithUnderscores>();

        AssertPositions(CreateKeys(typeInfo, "Name_", "Name", "Other_"), 1, 0, 2);
        AssertOriginalTypes(
            CreateKeys(typeInfo, "Name_", "Name", "Other_"),
            BasicTypeInfo.IntTypeInfo, BasicTypeInfo.StringTypeInfo, BasicTypeInfo.LongTypeInfo);
    }

    [Fact]
    public void TestRepeatedFields()
    {
        var pojoType = TypeInformation.Of<Order>();
        Keys keys = CreateKeys(pojoType, "Customer", "Customer.Age", "Customer");
        AssertPositions(keys, 1, 2, 1, 1, 2);
        AssertOriginalTypes(
            keys, TypeInformation.Of<Customer>(), BasicTypeInfo.IntTypeInfo, TypeInformation.Of<Customer>());

        AssertPositions(CreateKeys(TypeInformation.Of<Tuple2<int, int>>(), 1, 1, 0), 1, 1, 0);
    }

    /// <summary>The type of a field in a POJO or tuple is the one without <c>null</c>.</summary>
    [Fact]
    public void TestKeyFieldTypes()
    {
        Assert.Equal(
            [
                BasicTypeInfo.IntTypeInfo,
                BasicTypeInfo.IntTypeInfo,
                BasicTypeInfo.StringTypeInfo,
                BasicTypeInfo.IntTypeInfo,
                BasicTypeInfo.IntTypeInfo,
                BasicTypeInfo.StringTypeInfo,
            ],
            CreateKeys(TypeInformation.Of<Order>(), "*").GetKeyFieldTypes());
        Assert.Equal(
            [BasicTypeInfo.LongTypeInfo],
            CreateKeys(TypeInformation.Of<Tuple1<long?>>(), 0).GetKeyFieldTypes());
    }

    /// <summary>A type without fields can only be a key as a whole.</summary>
    [Fact]
    public void TestTypeWithoutFields()
    {
        AssertPositions(CreateKeys(BasicTypeInfo.IntTypeInfo, " _ "), 0);
        AssertPositions(CreateKeys(TypeInformation.Of<int[]>(), "*"), 0);

        Keys keys = CreateKeys(BasicTypeInfo.IntTypeInfo, "*", "*");
        AssertPositions(keys, 0, 0);
        AssertOriginalTypes(keys, BasicTypeInfo.IntTypeInfo);

        foreach (string expression in new[] { "", "f0", "*.*" })
        {
            var e = Assert.Throws<InvalidProgramException>(
                () => CreateKeys(BasicTypeInfo.IntTypeInfo, "*", expression));
            Assert.Equal(
                "Field expression must be equal to '*' or '_' for non-composite types.", e.Message);
        }
    }

    [Fact]
    public void TestNoExpressions()
    {
        Keys keys = CreateKeys(TypeInformation.Of<Order>(), Array.Empty<string>());

        Assert.True(keys.IsEmpty);
        Assert.Equal(0, keys.NumberOfKeyFields);
        AssertPositions(keys);
        AssertOriginalTypes(keys);
        Assert.Empty(keys.GetKeyFieldTypes());
    }

    [Fact]
    public void TestFullType()
    {
        var typeInfo = TypeInformation.Of<Order>();

        AssertPositions(new ExpressionKeys<Order>(typeInfo), 0, 1, 2, 3, 4, 5);
        AssertOriginalTypes(new ExpressionKeys<Order>(typeInfo), typeInfo);
    }

    [Fact]
    public void TestTypesThatAreNoKeys()
    {
        const string message = "This type (NullableList<String>) cannot be used as key.";

        AssertInvalid(message, () => CreateKeys(TypeInformation.Of<Tuple2<int, List<string>>>(), 0, 1));
        AssertInvalid(message, () => CreateKeys(TypeInformation.Of<Tuple2<int, List<string>>>(), "f0", "f1"));
        AssertInvalid(message, () => CreateKeys(TypeInformation.Of<Tuple2<int, List<string>>>(), "*"));
        // even if there is no expression
        AssertInvalid(message, () => CreateKeys(TypeInformation.Of<List<string>>(), Array.Empty<string>()));
        // the other fields can still be keys
        AssertPositions(CreateKeys(TypeInformation.Of<Tuple2<int, List<string>>>(), "f0"), 0);
    }

    // ------------------------------------------------------------------------
    //  Positions
    // ------------------------------------------------------------------------

    [Fact]
    public void TestInvalidPositions()
    {
        var tupleType = TypeInformation.Of<Tuple2<int, string>>();
        foreach (int position in new[] { -1, 2 })
        {
            var e = Assert.Throws<IndexOutOfRangeException>(() => CreateKeys(tupleType, 0, position));
            Assert.Equal("Tuple position is out of range: " + position, e.Message);
        }

        foreach (int[]? noPositions in new int[]?[] { null, [] })
        {
            var e = Assert.Throws<ArgumentException>(
                () => new ExpressionKeys<Tuple2<int, string>>(noPositions, tupleType));
            Assert.Equal("The grouping fields must not be empty.", e.Message);
        }

        const string noTuple =
            "Specifying keys via field positions is only valid for tuple data types. Type: ";
        AssertInvalid(noTuple + "Int32", () => CreateKeys(BasicTypeInfo.IntTypeInfo, 0));
        AssertInvalid(
            noTuple + TypeInformation.Of<Pojo1>(), () => CreateKeys(TypeInformation.Of<Pojo1>(), 0));
    }

    [Fact]
    public void TestTupleWithoutFields()
    {
        var typeInfo = TypeInformation.Of<Tuple0>();
        const string message = "Tuple size must be greater than 0. Size: 0";

        AssertInvalid(message, () => CreateKeys(typeInfo, 0));
        AssertInvalid(message, () => CreateKeysOfAllFields(typeInfo, []));
        AssertInvalid(message, () => ExpressionKeys.IsSortKey(0, typeInfo));
        AssertInvalid(
            "Unable to extract key from expression '*' on key Tuple0", () => CreateKeys(typeInfo, "*"));
        AssertInvalid(
            "Unable to extract key from expression 'f0' on key Tuple1<Tuple0>",
            () => CreateKeys(TypeInformation.Of<Tuple1<Tuple0>>(), " f0"));
    }

    // ------------------------------------------------------------------------
    //  Sort keys
    // ------------------------------------------------------------------------

    /// <summary>A POJO is not a sort key as a whole, because the order of its fields is arbitrary.</summary>
    [Theory]
    [InlineData("Id", true)]
    [InlineData(" Id ", true)]
    [InlineData("Customer", false)]
    [InlineData("Customer.Age", true)]
    [InlineData("Position", true)]
    [InlineData("Position.f1", true)]
    [InlineData("*", false)]
    [InlineData(" _ ", false)]
    public void TestIsSortKey(string expression, bool expected) =>
        Assert.Equal(expected, ExpressionKeys.IsSortKey(expression, TypeInformation.Of<Order>()));

    [Fact]
    public void TestIsSortKeyForPositions()
    {
        TypeInformation typeInfo = TypeInformation.Of<Tuple3<int, Customer, List<string>>>();

        Assert.True(ExpressionKeys.IsSortKey(0, typeInfo));
        Assert.False(ExpressionKeys.IsSortKey(1, typeInfo));
        Assert.False(ExpressionKeys.IsSortKey(2, typeInfo));
        foreach (int position in new[] { -1, 3 })
        {
            var e = Assert.Throws<IndexOutOfRangeException>(
                () => ExpressionKeys.IsSortKey(position, typeInfo));
            Assert.Equal("Tuple position is out of range: " + position, e.Message);
        }
    }

    [Fact]
    public void TestIsSortKeyForTypeWithoutFields()
    {
        Assert.True(ExpressionKeys.IsSortKey("*", BasicTypeInfo.IntTypeInfo));
        Assert.True(ExpressionKeys.IsSortKey("_", TypeInformation.Of<int[]>()));
        Assert.False(ExpressionKeys.IsSortKey("*", TypeInformation.Of<List<string>>()));
        AssertInvalid(
            "Field expression must be equal to '*' or '_' for atomic types.",
            () => ExpressionKeys.IsSortKey("f0", BasicTypeInfo.IntTypeInfo));
        AssertInvalid(
            "Specifying keys via field positions is only valid for tuple data types. Type: Int32",
            () => ExpressionKeys.IsSortKey(0, BasicTypeInfo.IntTypeInfo));
    }

    // ------------------------------------------------------------------------

    [Fact]
    public void TestInvalidArguments()
    {
        var typeInfo = TypeInformation.Of<Order>();

        Assert.Throws<ArgumentNullException>(() => new ExpressionKeys<Order>((string[])null!, typeInfo));
        Assert.Throws<ArgumentNullException>(() => new ExpressionKeys<Order>("*", null!));
        Assert.Throws<ArgumentNullException>(() => new ExpressionKeys<Order>(0, null!));
        Assert.Throws<ArgumentNullException>(() => CreateKeys(typeInfo, "*").AreCompatible(null!));
        AssertInvalid(
            "Expression key may not be null.", () => new ExpressionKeys<Order>((string)null!, typeInfo));
        AssertInvalid(
            "Expression key may not be null.",
            () => new ExpressionKeys<int>((string)null!, BasicTypeInfo.IntTypeInfo));
    }

    [Fact]
    public void TestToString() =>
        Assert.Equal(
            "ExpressionKeys: FlatFieldDescriptor [position=3 typeInfo=Int32]"
                + ".NamedFlatFieldDescriptor [name=Age position=1 typeInfo=Int32]"
                + ".NamedFlatFieldDescriptor [name=Country position=2 typeInfo=String]",
            CreateKeys(TypeInformation.Of<Order>(), "Id", "Customer").ToString());

    // ------------------------------------------------------------------------
    //  Utilities
    // ------------------------------------------------------------------------

    private static ExpressionKeys<T> CreateKeys<T>(TypeInformation<T> type, params string[] keyExpressions) =>
        new(keyExpressions, type);

    private static ExpressionKeys<T> CreateKeys<T>(TypeInformation<T> type, params int[] keyPositions) =>
        new(keyPositions, type);

    private static ExpressionKeys<T> CreateKeysOfAllFields<T>(TypeInformation<T> type, int[]? noPositions) =>
        new(noPositions, type, true);

    private static void AssertPositions(Keys keys, params int[] expected) =>
        Assert.Equal(expected, keys.ComputeLogicalKeyPositions());

    private static void AssertOriginalTypes(Keys keys, params TypeInformation[] expected) =>
        Assert.Equal(expected, keys.GetOriginalKeyFieldTypes());

    private static void AssertCompatible(Keys first, Keys second)
    {
        Assert.True(first.AreCompatible(second));
        Assert.True(second.AreCompatible(first));
    }

    private static void AssertInvalid(string expectedMessage, Func<object?> action) =>
        Assert.Equal(expectedMessage, Assert.Throws<InvalidProgramException>(action).Message);

    // ------------------------------------------------------------------------
    //  Test types
    // ------------------------------------------------------------------------

    public class Pojo1
    {
        public string? A;
        public string? B;
    }

    public class Pojo2
    {
        public string? A2;
        public string? B2;
    }

    public class PojoWithMultiplePojos
    {
        public Pojo1? P1;
        public Pojo2? P2;
        public int? I0;
    }

    public class PojoWithNonKeyField
    {
        public string? A;
        public TupleTypeInfoTest.NotComparable? B;
    }

    public class PojoWithUnderscores
    {
        public string? Name;
        public int Name_;
        public long Other_;
    }

    public class Order
    {
        public int Id;
        public int? Count;
        public Customer? Customer;
        public Tuple2<int, string>? Position;
    }

    public class Customer
    {
        public int Age;
        public string? Country;
    }
}
