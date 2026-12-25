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

using System.Numerics;
using FlinkNet.Api.Common.Functions;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Tuples;
using FlinkNet.Api.TypeUtils;
using FlinkNet.Types;
using Xunit;

namespace FlinkNet.Tests.Api.Common.TypeInfo;

using Types = FlinkNet.Api.Common.TypeInfo.Types;

/// <summary>Tests for <see cref="Types"/>. Java has none.</summary>
public class TypesTest
{
    [Fact]
    public void TestBasicTypes()
    {
        AssertDetected(Types.String);
        AssertDetected(Types.Byte);
        AssertDetected(Types.Boolean);
        AssertDetected(Types.Short);
        AssertDetected(Types.Int);
        AssertDetected(Types.Long);
        AssertDetected(Types.Float);
        AssertDetected(Types.Double);
        AssertDetected(Types.Char);
        AssertDetected(Types.BigDec);
        AssertDetected(Types.BigInt);
        AssertDetected(Types.LocalDate);
        AssertDetected(Types.LocalTime);
        AssertDetected(Types.LocalDateTime);
        AssertDetected(Types.Instant);
        AssertDetected(Types.Guid);
        AssertDetected(Types.TimeSpan);

        // the names of Java and the types of .NET
        Assert.Equal(typeof(sbyte), Types.Byte.TypeClass);
        Assert.Equal(typeof(decimal), Types.BigDec.TypeClass);
        Assert.Equal(typeof(BigInteger), Types.BigInt.TypeClass);
        Assert.Equal(typeof(DateTimeOffset), Types.Instant.TypeClass);
    }

    [Fact]
    public void TestRow()
    {
        Assert.Equal("Row(f0: String, f1: Int32)", Types.Row(Types.String, Types.Int).ToString());
        Assert.Equal(new RowTypeInfo(BasicTypeInfo.StringTypeInfo), Types.Row(Types.String));
        Assert.Equal("Row", Types.Row().ToString());
        Assert.Equal(
            "Row(name: String, number: Int32)",
            Types.RowNamed(["name", "number"], Types.String, Types.Int).ToString());
        Assert.Throws<ArgumentException>(() => Types.RowNamed(["name"], Types.String, Types.Int));
    }

    [Fact]
    public void TestTuple()
    {
        AssertDetected(Types.Tuple<Tuple2<string, int>>(Types.String, Types.Int));
        AssertDetected(Types.Tuple<Tuple2<string, int>>());
        AssertDetected(Types.Tuple<Pair>());
        AssertDetected(Types.Tuple<Tuple0>());
        Assert.IsType<TupleTypeInfo<Pair>>(Types.Tuple<Pair>());

        // the types of a row in a tuple have to be specified
        Assert.Equal(
            "Tuple2<Int32, Row(f0: String)>",
            Types.Tuple<Tuple2<int, Row>>(Types.Int, Types.Row(Types.String)).ToString());

        var e = Assert.Throws<InvalidTypesException>(Types.Tuple<PairWithMoreData>);
        Assert.StartsWith("Tuple type expected but was: PojoType<", e.Message);
        Assert.Throws<ArgumentException>(() => Types.Tuple<Tuple2<string, int>>(Types.Int, Types.Int));
    }

    [Fact]
    public void TestPojo()
    {
        AssertDetected(Types.Pojo<Person>());
        Assert.Equal(
            Types.Pojo<Person>(),
            Types.Pojo<Person>(
                new Dictionary<string, TypeInformation> { ["Name"] = Types.String, ["Age"] = Types.Int }));

        // a type that cannot be detected can be specified, also that of an inherited field
        TypeInformation<PersonWithRow> withRow = Types.Pojo<PersonWithRow>(
            new Dictionary<string, TypeInformation>
            {
                ["Row"] = Types.Row(Types.Int),
                ["Name"] = Types.String,
                ["Age"] = Types.Int,
            });
        Assert.Contains("Row(f0: Int32)", withRow.ToString());
        Assert.Throws<InvalidTypesException>(Types.Pojo<PersonWithRow>);

        var e = Assert.Throws<InvalidTypesException>(Types.Pojo<string>);
        Assert.Equal("POJO type expected but was: String", e.Message);
        e = Assert.Throws<InvalidTypesException>(
            () => Types.Pojo<Person>(new Dictionary<string, TypeInformation> { ["Size"] = Types.Int }));
        Assert.Equal("Field 'Size' could not be accessed.", e.Message);
    }

    [Fact]
    public void TestArrays()
    {
        AssertDetected(Types.PrimitiveArray(Types.Boolean));
        AssertDetected(Types.PrimitiveArray(Types.Byte));
        AssertDetected(Types.PrimitiveArray(Types.Short));
        AssertDetected(Types.PrimitiveArray(Types.Int));
        AssertDetected(Types.PrimitiveArray(Types.Long));
        AssertDetected(Types.PrimitiveArray(Types.Float));
        AssertDetected(Types.PrimitiveArray(Types.Double));
        AssertDetected(Types.PrimitiveArray(Types.Char));
        AssertDetected(Types.PrimitiveArray<byte>());
        AssertDetected(Types.PrimitiveArray<int>());

        var e = Assert.Throws<ArgumentException>(() => Types.PrimitiveArray(Types.String));
        Assert.Equal("Invalid element type for a primitive array.", e.Message);
        Assert.Throws<ArgumentException>(() => Types.PrimitiveArray<int?>());
        Assert.Throws<ArgumentNullException>(() => Types.PrimitiveArray<int>(null!));

        AssertDetected(Types.ObjectArray(Types.String));
        AssertDetected(Types.ObjectArray(Types.Tuple<Tuple2<string, int>>()));
        AssertDetected(Types.ObjectArray(Types.LocalDate));
        Assert.IsType<BasicArrayTypeInfo<string[], string>>(Types.ObjectArray(Types.String));
        Assert.Equal(
            "ObjectArrayTypeInfo<Row(f0: Int32)>", Types.ObjectArray(Types.Row(Types.Int)).ToString());
        Assert.Throws<ArgumentNullException>(() => Types.ObjectArray<Uri>(null!));
    }

    [Fact]
    public void TestOtherTypes()
    {
        AssertDetected(Types.Value<StringValue>());
        AssertDetected(Types.Enum<RowKind>());
        AssertDetected(Types.Either(Types.String, Types.Int));
        Assert.Equal(
            "Either <Row(f0: Int32), Int32>", Types.Either(Types.Row(Types.Int), Types.Int).ToString());

        // unlike these, the detected collections can be null
        Assert.Equal(new ListTypeInfo<int>(BasicTypeInfo.IntTypeInfo), Types.List(Types.Int));
        Assert.Equal(new SetTypeInfo<int>(BasicTypeInfo.IntTypeInfo), Types.Set(Types.Int));
        Assert.Equal(
            new MapTypeInfo<string, int>(BasicTypeInfo.StringTypeInfo, BasicTypeInfo.IntTypeInfo),
            Types.Map(Types.String, Types.Int));
    }

    private static void AssertDetected<T>(TypeInformation<T> typeInfo) =>
        Assert.Equal(TypeInformation.Of<T>(), typeInfo);

    public class Pair : Tuple2<string, int>;

    public class PairWithMoreData : Tuple2<string, int>
    {
        public int More;
    }

    public class Person
    {
        public string? Name { get; set; }

        public int Age;
    }

    public class PersonWithRow : Person
    {
        public Row? Row { get; set; }
    }
}
