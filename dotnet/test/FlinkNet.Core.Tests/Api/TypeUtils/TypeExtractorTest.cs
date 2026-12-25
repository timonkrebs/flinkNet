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
using FlinkNet.Api.Common;
using FlinkNet.Api.Common.Functions;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Tuples;
using FlinkNet.Api.TypeUtils;
using FlinkNet.Core.Memory;
using FlinkNet.Tests.Api.Common.TypeUtils;
using FlinkNet.Types;
using Xunit;
using Tuple = FlinkNet.Api.Tuples.Tuple;

namespace FlinkNet.Tests.Api.TypeUtils;

/// <summary>
/// Tests for <see cref="TypeExtractor"/>.
///
/// <para>PORT NOTE: Java's tests determine most types from a function. Here, the type itself is
/// given.</para>
/// </summary>
public class TypeExtractorTest
{
    [Fact]
    public void TestBasicType()
    {
        AssertTypeInfo(BasicTypeInfo.StringTypeInfo);
        AssertTypeInfo(BasicTypeInfo.BooleanTypeInfo);
        AssertTypeInfo(BasicTypeInfo.ByteTypeInfo);
        AssertTypeInfo(BasicTypeInfo.ShortTypeInfo);
        AssertTypeInfo(BasicTypeInfo.IntTypeInfo);
        AssertTypeInfo(BasicTypeInfo.LongTypeInfo);
        AssertTypeInfo(BasicTypeInfo.FloatTypeInfo);
        AssertTypeInfo(BasicTypeInfo.DoubleTypeInfo);
        AssertTypeInfo(BasicTypeInfo.CharTypeInfo);
        AssertTypeInfo(BasicTypeInfo.BigIntTypeInfo);
        AssertTypeInfo(BasicTypeInfo.BigDecTypeInfo);
        AssertTypeInfo(BasicTypeInfo.InstantTypeInfo);
        AssertTypeInfo(BasicTypeInfo.GuidTypeInfo);
        AssertTypeInfo(BasicTypeInfo.TimeSpanTypeInfo);

        Assert.Equal(BasicTypeInfo.BooleanTypeInfo, TypeExtractor.GetForObject(true));
    }

    [Fact]
    public void TestBigBasicTypes()
    {
        var expected = new TupleTypeInfo<Tuple2<BigInteger, decimal>>(
            BasicTypeInfo.BigIntTypeInfo, BasicTypeInfo.BigDecTypeInfo);

        AssertTypeInfo(expected);
        Assert.Equal(expected, TypeExtractor.GetForObject(new Tuple2<BigInteger, decimal>(42, 42.42m)));
    }

    /// <summary>In Java, these types need explicit type information, or Kryo serializes them.</summary>
    [Fact]
    public void TestDatesAndTimes()
    {
        AssertTypeInfo(LocalTimeTypeInfo.LocalDate);
        AssertTypeInfo(LocalTimeTypeInfo.LocalTime);
        AssertTypeInfo(LocalTimeTypeInfo.LocalDateTime);
    }

    [Fact]
    public void TestTupleWithBasicTypes()
    {
        var expected = new TupleTypeInfo<Tuple9<int, long, double, float, bool, string, char, short, sbyte>>(
            BasicTypeInfo.IntTypeInfo,
            BasicTypeInfo.LongTypeInfo,
            BasicTypeInfo.DoubleTypeInfo,
            BasicTypeInfo.FloatTypeInfo,
            BasicTypeInfo.BooleanTypeInfo,
            BasicTypeInfo.StringTypeInfo,
            BasicTypeInfo.CharTypeInfo,
            BasicTypeInfo.ShortTypeInfo,
            BasicTypeInfo.ByteTypeInfo);

        AssertTypeInfo(expected);
        Assert.Equal(
            expected,
            TypeExtractor.GetForObject(
                new Tuple9<int, long, double, float, bool, string, char, short, sbyte>(
                    1, 1L, 1.0, 1.0F, false, "Hello World", 'w', 1, 1)));
    }

    [Fact]
    public void TestTupleWithTuples()
    {
        var expected = new TupleTypeInfo<Tuple3<Tuple1<string>, Tuple1<int>, Tuple2<long, long>>>(
            new TupleTypeInfo<Tuple1<string>>(BasicTypeInfo.StringTypeInfo),
            new TupleTypeInfo<Tuple1<int>>(BasicTypeInfo.IntTypeInfo),
            new TupleTypeInfo<Tuple2<long, long>>(BasicTypeInfo.LongTypeInfo, BasicTypeInfo.LongTypeInfo));

        AssertTypeInfo(expected);
        Assert.Equal(
            expected,
            TypeExtractor.GetForObject(
                new Tuple3<Tuple1<string>, Tuple1<int>, Tuple2<long, long>>(
                    new Tuple1<string>("hello"), new Tuple1<int>(1), new Tuple2<long, long>(2L, 3L))));
    }

    [Fact]
    public void TestTuple0() => AssertTypeInfo(new TupleTypeInfo<Tuple0>());

    [Fact]
    public void TestSubclassOfTuple()
    {
        var expected = new TupleTypeInfo<CustomTuple>(
            BasicTypeInfo.StringTypeInfo, BasicTypeInfo.IntTypeInfo);

        AssertTypeInfo(expected);
        Assert.Equal(expected, TypeExtractor.GetForObject(new CustomTuple { MyField1 = "hello" }));
    }

    [Fact]
    public void TestTupleWithPojo()
    {
        var expected = new TupleTypeInfo<Tuple2<long, CustomType>>(
            BasicTypeInfo.LongTypeInfo,
            Assert.IsType<PojoTypeInfo<CustomType>>(TypeInformation.Of<CustomType>()));

        AssertTypeInfo(expected);
        Assert.Equal(
            expected,
            TypeExtractor.GetForObject(
                new Tuple2<long, CustomType>(1L, new CustomType { MyField1 = "Hello", MyField2 = 1 })));

        AssertFlatField("f0", 0, typeof(long));
        AssertFlatField("f1.MyField1", 1, typeof(string));
        AssertFlatField("f1.MyField2", 2, typeof(int));

        void AssertFlatField(string expression, int position, Type type)
        {
            FlatFieldDescriptor field = Assert.Single(expected.GetFlatFields(expression));
            Assert.Equal(position, field.Position);
            Assert.Equal(type, field.Type.TypeClass);
        }
    }

    [Fact]
    public void TestValue()
    {
        AssertTypeInfo(ValueTypeInfo.StringValueTypeInfo);
        AssertTypeInfo(new ValueTypeInfo<CustomValue>());

        Assert.Equal(ValueTypeInfo.StringValueTypeInfo, TypeExtractor.GetForObject(new StringValue("Hello")));
    }

    [Fact]
    public void TestTupleOfValues()
    {
        var expected = new TupleTypeInfo<Tuple2<StringValue, IntValue>>(
            ValueTypeInfo.StringValueTypeInfo, ValueTypeInfo.IntValueTypeInfo);

        AssertTypeInfo(expected);
        Assert.Equal(
            expected,
            TypeExtractor.GetForObject(
                new Tuple2<StringValue, IntValue>(new StringValue("x"), new IntValue(1))));
    }

    [Fact]
    public void TestEnumType()
    {
        AssertTypeInfo(new EnumTypeInfo<MyEnum>());
        AssertTypeInfo(new TupleTypeInfo<Tuple2<MyEnum, MyEnum?>>(
            new EnumTypeInfo<MyEnum>(), new EnumTypeInfo<MyEnum>()));
        Assert.Equal(new EnumTypeInfo<MyEnum>(), TypeExtractor.GetForObject(MyEnum.One));
    }

    [Fact]
    public void TestEnumAsKey()
    {
        var typeInfo = Assert.IsType<TupleTypeInfo<Tuple2<MyEnum?, int>>>(
            TypeInformation.Of<Tuple2<MyEnum?, int>>());
        TypeComparator<Tuple2<MyEnum?, int>> comparator =
            typeInfo.CreateComparator([0], [true], 0, new ExecutionConfig());

        Assert.True(comparator.Compare(new(MyEnum.One, 2), new(MyEnum.Two, 1)) < 0);
        Assert.Equal(0, comparator.Compare(new(MyEnum.Two, 2), new(MyEnum.Two, 1)));
        Assert.Throws<NullKeyFieldException>(() => comparator.Hash(new(null, 1)));
    }

    [Fact]
    public void TestGenericsNotInSuperclass() =>
        AssertTypeInfo(
            new TupleTypeInfo<LongKeyValue<string>>(
                BasicTypeInfo.LongTypeInfo, BasicTypeInfo.StringTypeInfo));

    [Fact]
    public void TestChainedGenericsNotInSuperclass() =>
        AssertTypeInfo(
            new TupleTypeInfo<ChainedTwo<int>>(
                BasicTypeInfo.StringTypeInfo, BasicTypeInfo.LongTypeInfo, BasicTypeInfo.IntTypeInfo));

    [Fact]
    public void TestGenericsInDirectSuperclass() =>
        AssertTypeInfo(
            new TupleTypeInfo<ChainedThree>(
                BasicTypeInfo.StringTypeInfo, BasicTypeInfo.LongTypeInfo, BasicTypeInfo.StringTypeInfo));

    [Fact]
    public void TestGenericsNotInSuperclassWithNonGenericClassAtEnd() =>
        AssertTypeInfo(
            new TupleTypeInfo<ChainedFour>(
                BasicTypeInfo.StringTypeInfo, BasicTypeInfo.LongTypeInfo, BasicTypeInfo.StringTypeInfo));

    [Fact]
    public void TestMissingGenerics()
    {
        AssertUnsupported(
            typeof(Tuple2<,>),
            $"type '{typeof(Tuple2<,>)}': Tuple needs to be parameterized by using generics.");
        AssertUnsupported(
            typeof(List<>), $"type '{typeof(List<>)}': Its generic parameters are not specified.");
    }

    [Fact]
    public void TestTupleSupertype() =>
        AssertUnsupported(
            typeof(Tuple1<Tuple>),
            $"type '{typeof(Tuple)}' of field F0 in '{typeof(Tuple1<Tuple>)}': Usage of class Tuple as a"
                + " type is not allowed. Use a concrete subclass (e.g. Tuple1, Tuple2, etc.) instead.");

    [Fact]
    public void TestSameGenericVariable() =>
        AssertTypeInfo(
            new TupleTypeInfo<SameTypeVariable<string>>(
                BasicTypeInfo.StringTypeInfo, BasicTypeInfo.StringTypeInfo));

    [Fact]
    public void TestNestedTupleGenerics()
    {
        AssertTypeInfo(
            new TupleTypeInfo<Nested<string, int>>(
                BasicTypeInfo.StringTypeInfo,
                new TupleTypeInfo<Tuple2<int, int>>(BasicTypeInfo.IntTypeInfo, BasicTypeInfo.IntTypeInfo)));

        var nested = new TupleTypeInfo<Nested<int, bool>>(
            BasicTypeInfo.IntTypeInfo,
            new TupleTypeInfo<Tuple2<bool, bool>>(
                BasicTypeInfo.BooleanTypeInfo, BasicTypeInfo.BooleanTypeInfo));
        AssertTypeInfo(
            new TupleTypeInfo<Nested2<bool>>(
                BasicTypeInfo.BooleanTypeInfo,
                new TupleTypeInfo<Tuple2<Nested<int, bool>, Nested<int, bool>>>(nested, nested)));
    }

    /// <summary>A class that directly extends <see cref="Tuple"/> needs type parameters for the
    /// types of its fields.</summary>
    [Fact]
    public void TestCustomTupleClass()
    {
        AssertTypeInfo(new TupleTypeInfo<OwnTuple<int>>(BasicTypeInfo.IntTypeInfo));

        AssertUnsupported(
            typeof(OwnTupleWithoutGenerics),
            $"type '{typeof(OwnTupleWithoutGenerics)}': Tuple needs to be parameterized by using generics.");
        AssertUnsupported(
            typeof(OwnTupleWithOtherField<int>),
            $"type '{typeof(OwnTupleWithOtherField<int>)}': The field at position 0 is of type"
                + " System.String, but its type information is for System.Int32.");
    }

    /// <summary>The types of a tuple's fields are known, even if the values are null.</summary>
    [Fact]
    public void TestNullableFields()
    {
        var expected = new TupleTypeInfo<Tuple2<int?, string>>(
            BasicTypeInfo.IntTypeInfo, BasicTypeInfo.StringTypeInfo);

        AssertTypeInfo(expected);
        Assert.Equal(expected, TypeExtractor.GetForObject(new Tuple2<int?, string>()));
        AssertTypeInfo(new TupleTypeInfo<Tuple2<decimal?, DateTime?>>(
            BasicTypeInfo.BigDecTypeInfo, LocalTimeTypeInfo.LocalDateTime));
        AssertUnsupported(
            typeof(int?),
            $"type '{typeof(int?)}': Only fields, elements and state can be nullable. Use 'System.Int32'"
                + " instead.");
        AssertUnsupported(typeof(DateTime?), "Use 'System.DateTime' instead.");
    }

    // --------------------------------------------------------------------------------------------
    //  Arrays
    // --------------------------------------------------------------------------------------------

    [Fact]
    public void TestBasicArray()
    {
        AssertTypeInfo(BasicArrayTypeInfo.StringArrayTypeInfo);
        AssertTypeInfo(BasicArrayTypeInfo.BooleanArrayTypeInfo);
        AssertTypeInfo(BasicArrayTypeInfo.ByteArrayTypeInfo);
        AssertTypeInfo(BasicArrayTypeInfo.ShortArrayTypeInfo);
        AssertTypeInfo(BasicArrayTypeInfo.IntArrayTypeInfo);
        AssertTypeInfo(BasicArrayTypeInfo.LongArrayTypeInfo);
        AssertTypeInfo(BasicArrayTypeInfo.FloatArrayTypeInfo);
        AssertTypeInfo(BasicArrayTypeInfo.DoubleArrayTypeInfo);
        AssertTypeInfo(BasicArrayTypeInfo.CharArrayTypeInfo);
    }

    [Fact]
    public void TestCustomArray()
    {
        var info = Assert.IsType<ObjectArrayTypeInfo<CustomType[], CustomType>>(
            TypeInformation.Of<CustomType[]>());

        Assert.IsType<PojoTypeInfo<CustomType>>(info.ComponentInfo);
    }

    [Fact]
    public void TestTupleArray()
    {
        AssertTypeInfo(ObjectArrayTypeInfo.GetInfoFor(
            new TupleTypeInfo<Tuple2<string, string>>(
                BasicTypeInfo.StringTypeInfo, BasicTypeInfo.StringTypeInfo)));
        AssertTypeInfo(ObjectArrayTypeInfo.GetInfoFor(
            new TupleTypeInfo<LongKeyValue<bool>>(
                BasicTypeInfo.LongTypeInfo, BasicTypeInfo.BooleanTypeInfo)));
    }

    [Fact]
    public void TestEnumArray() => AssertTypeInfo(ObjectArrayTypeInfo.GetInfoFor(new EnumTypeInfo<MyEnum>()));

    /// <summary>As in Java, each element has a flag that says whether it is null.</summary>
    [Fact]
    public void TestArrayOfNumbersAndDates()
    {
        AssertTypeInfo(ObjectArrayTypeInfo.GetInfoFor(BasicTypeInfo.BigDecTypeInfo));
        AssertTypeInfo(ObjectArrayTypeInfo.GetInfoFor(LocalTimeTypeInfo.LocalDateTime));

        var config = new ExecutionConfig().SerializerConfig;
        TypeSerializer<decimal[]> serializer = TypeInformation.Of<decimal[]>().CreateSerializer(config);
        TypeSerializer<decimal?[]> nullableSerializer =
            TypeInformation.Of<decimal?[]>().CreateSerializer(config);
        decimal[] array = [1m, 1.5m];
        decimal?[] arrayWithNull = [1m, null];
        byte[] data = SerializerTestUtils.Write(serializer, array);
        byte[] dataWithNull = SerializerTestUtils.Write(nullableSerializer, arrayWithNull);

        Assert.Equal("0000000201000000020000000001000000050F00000001", Convert.ToHexString(data));
        Assert.Equal("0000000201000000020000000000", Convert.ToHexString(dataWithNull));
        Assert.Equal(array, SerializerTestUtils.Read(serializer, data));
        Assert.Equal(new decimal?[] { 1m, 1.5m }, SerializerTestUtils.Read(nullableSerializer, data));
        Assert.Equal(arrayWithNull, SerializerTestUtils.Read(nullableSerializer, dataWithNull));
        Assert.Throws<IOException>(() => SerializerTestUtils.Read(serializer, dataWithNull));
    }

    [Fact]
    public void TestTupleWithPrimitiveArray()
    {
        AssertTypeInfo(
            new TupleTypeInfo<Tuple9<
                int[], double[], long[], sbyte[], char[], float[], short[], bool[], string[]>>(
                PrimitiveArrayTypeInfo.IntPrimitiveArrayTypeInfo,
                PrimitiveArrayTypeInfo.DoublePrimitiveArrayTypeInfo,
                PrimitiveArrayTypeInfo.LongPrimitiveArrayTypeInfo,
                PrimitiveArrayTypeInfo.SBytePrimitiveArrayTypeInfo,
                PrimitiveArrayTypeInfo.CharPrimitiveArrayTypeInfo,
                PrimitiveArrayTypeInfo.FloatPrimitiveArrayTypeInfo,
                PrimitiveArrayTypeInfo.ShortPrimitiveArrayTypeInfo,
                PrimitiveArrayTypeInfo.BooleanPrimitiveArrayTypeInfo,
                BasicArrayTypeInfo.StringArrayTypeInfo));
        AssertTypeInfo(PrimitiveArrayTypeInfo.BytePrimitiveArrayTypeInfo);
    }

    [Fact]
    public void TestMultiDimensionalArray()
    {
        Assert.Equal(
            "ObjectArrayTypeInfo<ObjectArrayTypeInfo<Tuple2<Int32, Double>>>",
            TypeInformation.Of<Tuple2<int, double>[][]>().ToString());
        Assert.Equal(
            "ObjectArrayTypeInfo<ObjectArrayTypeInfo<Int32[]>>", TypeInformation.Of<int[][][]>().ToString());
        Assert.Equal(
            "ObjectArrayTypeInfo<ObjectArrayTypeInfo<BasicArrayTypeInfo<Int32>>>",
            TypeInformation.Of<int?[][][]>().ToString());
        Assert.Equal(
            $"ObjectArrayTypeInfo<ObjectArrayTypeInfo<{TypeInformation.Of<CustomType>()}>>",
            TypeInformation.Of<CustomType[][]>().ToString());
    }

    /// <summary>Arrays of basic types are not the only ones whose elements can be nullable.</summary>
    [Fact]
    public void TestArrayWithNullableElements()
    {
        TypeInformation<MyEnum?[]> info = TypeInformation.Of<MyEnum?[]>();
        Assert.Equal($"ObjectArrayTypeInfo<{new EnumTypeInfo<MyEnum>()}>", info.ToString());
        Assert.Equal(info, TypeInformation.Of<MyEnum?[]>());
        Assert.Equal(info.GetHashCode(), TypeInformation.Of<MyEnum?[]>().GetHashCode());
        Assert.False(info.Equals(TypeInformation.Of<MyEnum[]>()));

        TypeSerializer<MyEnum?[]> serializer = info.CreateSerializer(new ExecutionConfig().SerializerConfig);
        MyEnum?[] array = [MyEnum.Two, null, MyEnum.One];
        byte[] data = SerializerTestUtils.Write(serializer, array);

        Assert.Equal("000000030100000001000100000000", Convert.ToHexString(data));
        Assert.Equal(array, SerializerTestUtils.Read(serializer, data));
        Assert.Equal(array, serializer.Copy(array));
        Assert.Equal(
            serializer, SerializerTestUtils.WriteAndReadSnapshot(serializer).RestoreSerializer());
    }

    // --------------------------------------------------------------------------------------------
    //  Collections
    // --------------------------------------------------------------------------------------------

    /// <summary>Java uses Kryo for a class such as <c>LinkedList</c>, for raw types, and for lists of type
    /// variables.</summary>
    [Fact]
    public void TestCollectionTypes()
    {
        TypeInformation<PojoWithCollections<int>> typeInfo =
            TypeInformation.Of<PojoWithCollections<int>>();

        AssertCollectionTypes(typeInfo);
        AssertCollectionTypes(TypeExtractor.GetForObject(new PojoWithCollections<int>()));

        static void AssertCollectionTypes(TypeInformation typeInfo)
        {
            var pojoType = Assert.IsType<PojoTypeInfo<PojoWithCollections<int>>>(typeInfo);
            Assert.Equal(
                [
                    ("CollectionVal", new NullableListTypeInfo<string>()),
                    ("GenericListVal", new NullableListTypeInfo<int>()),
                    ("ListVal", new NullableListTypeInfo<string>()),
                    ("MapVal", new NullableMapTypeInfo<string, int>()),
                    ("SetVal", new NullableSetTypeInfo<string>()),
                ],
                Enumerable.Range(0, pojoType.Arity)
                    .Select(pojoType.GetPojoFieldAt)
                    .Select(field => (field.Name, field.TypeInformation)));
        }

        AssertUnsupported(
            typeof(LinkedList<string>), $"type '{typeof(LinkedList<string>)}': Only basic types");
        AssertUnsupported(
            typeof(System.Collections.IList), "type 'System.Collections.IList': Only basic types");
        AssertUnsupported(
            typeof(Tuple1<System.Collections.ArrayList>), "type 'System.Collections.ArrayList' of field F0");
    }

    /// <summary>The type information of the interfaces is that of Java. The other types have the same, but
    /// for their own type.</summary>
    [Fact]
    public void TestDeclaredTypesOfCollections()
    {
        AssertTypeInfo(new NullableListTypeInfo<int?>());
        AssertTypeInfo(new NullableMapTypeInfo<string, int?>());
        AssertTypeInfo(new NullableSetTypeInfo<int?>());

        AssertConverted<List<int>>(new NullableListTypeInfo<int>());
        AssertConverted<IReadOnlyList<int>>(new NullableListTypeInfo<int>());
        AssertConverted<ICollection<int>>(new NullableListTypeInfo<int>());
        AssertConverted<IReadOnlyCollection<int>>(new NullableListTypeInfo<int>());
        AssertConverted<IEnumerable<int>>(new NullableListTypeInfo<int>());
        AssertConverted<Dictionary<int, long>>(new NullableMapTypeInfo<int, long>());
        AssertConverted<IReadOnlyDictionary<int, long>>(new NullableMapTypeInfo<int, long>());
        AssertConverted<HashSet<int>>(new NullableSetTypeInfo<int>());
        AssertConverted<IReadOnlySet<int>>(new NullableSetTypeInfo<int>());

        static void AssertConverted<T>(TypeInformation expected)
        {
            TypeInformation<T> typeInfo = TypeInformation.Of<T>();
            Assert.Equal(expected, typeInfo.WithoutConversion);
            Assert.Equal(expected.ToString(), typeInfo.ToString());
            Assert.Equal(typeof(T), typeInfo.TypeClass);
            Assert.Equal((0, 1), (typeInfo.Arity, typeInfo.TotalFields));
            Assert.False(typeInfo.IsKeyType);
            Assert.Equal(typeInfo, TypeInformation.Of<T>());
            Assert.Equal(typeInfo.GetHashCode(), TypeInformation.Of<T>().GetHashCode());
            Assert.False(typeInfo.Equals(expected));
            Assert.False(expected.Equals(typeInfo));
        }
    }

    [Fact]
    public void TestNestedCollections()
    {
        Assert.Equal(
            "NullableMap<String, NullableList<NullableSet<Int32>>>",
            TypeInformation.Of<Dictionary<string, List<HashSet<int?>>>>().ToString());
        Assert.Equal(
            "NullableList<ObjectArrayTypeInfo<NullableList<Tuple2<String, NullableList<Int32[]>>>>>",
            TypeInformation.Of<List<List<Tuple2<string, IList<int[]>>>[]>>().ToString());
        AssertTypeInfo(
            new NullableListTypeInfo<CustomType>(
                Assert.IsType<PojoTypeInfo<CustomType>>(TypeInformation.Of<CustomType>())));
        AssertTypeInfo(
            new TupleTypeInfo<Tuple2<List<int>, IReadOnlySet<MyEnum>>>(
                new NullableListTypeInfo<int>(), new NullableSetTypeInfo<MyEnum>()));
    }

    /// <summary>The classes that a field gets are those that serializers create, whatever the original
    /// class was.</summary>
    [Fact]
    public void TestSerializerOfCollections()
    {
        TypeSerializer<PojoWithCollections<int>> serializer = TypeInformation.Of<PojoWithCollections<int>>()
            .CreateSerializer(new ExecutionConfig().SerializerConfig);
        var pojo = new PojoWithCollections<int>
        {
            MapVal = new() { ["a"] = 1 },
            ListVal = ["b", null],
            CollectionVal = new SortedSet<string> { "d", "c" },
            SetVal = new SortedSet<string> { "f", "e" },
        };

        PojoWithCollections<int> copy =
            SerializerTestUtils.Read(serializer, SerializerTestUtils.Write(serializer, pojo));

        Assert.Equal(1, Assert.Single(copy.MapVal!).Value);
        Assert.Equal(["b", null], copy.ListVal);
        Assert.Equal(["c", "d"], Assert.IsType<List<string>>(copy.CollectionVal));
        Assert.True(Assert.IsType<HashSet<string>>(copy.SetVal).SetEquals(["e", "f"]));
        Assert.Null(copy.GenericListVal);
    }

    /// <summary>As in Java, collections cannot be keys.</summary>
    [Fact]
    public void TestCollectionAsKey()
    {
        var typeInfo = Assert.IsType<TupleTypeInfo<Tuple2<List<int>, int>>>(
            TypeInformation.Of<Tuple2<List<int>, int>>());

        Assert.Equal(2, typeInfo.TotalFields);
        Assert.NotNull(typeInfo.CreateComparator([1], [true], 0, new ExecutionConfig()));
        Assert.Throws<ArgumentException>(
            () => typeInfo.CreateComparator([0], [true], 0, new ExecutionConfig()));
    }

    /// <summary>The extracted type information can create serializers and comparators, also for
    /// nested tuples.</summary>
    [Fact]
    public void TestSerializerAndComparator()
    {
        var config = new ExecutionConfig();
        var typeInfo = Assert.IsType<TupleTypeInfo<Tuple2<int?, Nested<string, long>>>>(
            TypeInformation.Of<Tuple2<int?, Nested<string, long>>>());
        TypeSerializer<Tuple2<int?, Nested<string, long>>> serializer =
            typeInfo.CreateSerializer(config.SerializerConfig);
        TypeComparator<Tuple2<int?, Nested<string, long>>> comparator =
            typeInfo.CreateComparator([typeInfo.GetFlatFields("f1.f1.f0")[0].Position], [true], 0, config);

        var output = new DataOutputSerializer(64);
        var first = new Tuple2<int?, Nested<string, long>>(2, new() { F0 = "x", F1 = new(5, 6) });
        serializer.Serialize(first, output);
        Tuple2<int?, Nested<string, long>> copy =
            serializer.Deserialize(new DataInputDeserializer(output.GetCopyOfBuffer()));

        Assert.Equal(first, copy);
        Assert.IsType<Nested<string, long>>(copy.F1);
        copy.F1!.F1!.F0 = 7;
        Assert.True(comparator.Compare(first, copy) < 0);
    }

    // --------------------------------------------------------------------------------------------
    //  Types without type information
    // --------------------------------------------------------------------------------------------

    /// <summary>Java uses Kryo for most of these types. Some of them have type information in Java
    /// that is not ported yet.</summary>
    [Fact]
    public void TestUnsupportedTypes()
    {
        Type[] types =
        [
            typeof(object), typeof(ITestable), typeof(StructType), typeof(Enum), typeof(Array),
            typeof(Queue<int>), typeof(Half), typeof(byte), typeof((int, int)), typeof(Uri),
            typeof(Action), typeof(System.Text.StringBuilder), typeof(int).MakePointerType(),
        ];
        foreach (Type type in types)
        {
            AssertUnsupported(
                type,
                $"type '{type}': Only basic types such as int, string, decimal and DateTime, enums, IValue"
                    + " types, tuples such as Tuple2, POJOs, which are public classes or records, arrays,"
                    + " List, Dictionary, HashSet and their interfaces, and types with a TypeInfoFactory are"
                    + " supported.");
        }
    }

    [Fact]
    public void TestUnsupportedTypeOfNestedField()
    {
        AssertUnsupported(
            typeof(Tuple2<int, Tuple2<Tuple1<object>, int>>),
            $"type '{typeof(object)}' of field F1.F0.F0 in"
                + $" '{typeof(Tuple2<int, Tuple2<Tuple1<object>, int>>)}': ");
        AssertUnsupported(
            typeof(Tuple2<int, Tuple1<object>[][]>),
            $"type '{typeof(object)}' of field F1.F0 in '{typeof(Tuple2<int, Tuple1<object>[][]>)}': ");
    }

    [Fact]
    public void TestUnsupportedArrays()
    {
        AssertUnsupported(
            typeof(Half[]), $"type '{typeof(Half)}' in '{typeof(Half[])}': Only basic types");
        AssertUnsupported(
            typeof(Half?[]), $"type '{typeof(Half)}' in '{typeof(Half?[])}': Only basic types");
        // the runtime treats a uint[] as an int[]
        AssertUnsupported(typeof(uint[]), $"type '{typeof(uint)}' in '{typeof(uint[])}': Only basic types");
        AssertUnsupported(
            typeof(Tuple1<int[,]>),
            $"type '{typeof(int[,])}' of field F0 in '{typeof(Tuple1<int[,]>)}': Use an array of arrays such"
                + " as int[][] instead of a multidimensional array.");
    }

    [Fact]
    public void TestUnsupportedElementsOfCollections()
    {
        AssertUnsupported(
            typeof(List<Half>), $"type '{typeof(Half)}' in '{typeof(List<Half>)}': Only basic types");
        AssertUnsupported(
            typeof(Tuple1<Dictionary<string, HashSet<Half?>>>),
            $"type '{typeof(Half)}' of field F0 in"
                + $" '{typeof(Tuple1<Dictionary<string, HashSet<Half?>>>)}': Only basic types");
        AssertUnsupported(
            typeof(IDictionary<Uri, string>),
            $"type '{typeof(Uri)}' in '{typeof(IDictionary<Uri, string>)}': Only basic types");
    }

    /// <summary>Java already fails with a <c>StackOverflowError</c>, which would end the process in
    /// .NET.</summary>
    [Fact]
    public void TestRecursiveTypes()
    {
        AssertUnsupported(
            typeof(Node),
            $"type '{typeof(Node)}' of field F1 in '{typeof(Node)}': The type contains itself.");
        AssertUnsupported(
            typeof(Tuple1<Tuple1<Node>>),
            $"type '{typeof(Node)}' of field F0.F0.F1 in '{typeof(Tuple1<Tuple1<Node>>)}': ");
        AssertUnsupported(
            typeof(Parent),
            $"type '{typeof(Parent)}' of field F0.F0 in '{typeof(Parent)}': The type contains itself.");
        AssertUnsupported(
            typeof(NodeWithArray),
            $"type '{typeof(NodeWithArray)}' of field Children in '{typeof(NodeWithArray)}': The type"
                + " contains itself.");
        AssertUnsupported(
            typeof(NodeWithList),
            $"type '{typeof(NodeWithList)}' of field Children in '{typeof(NodeWithList)}': The type"
                + " contains itself.");
    }

    /// <summary>The type arguments of a class can lead to ever larger types. Java uses Kryo for each class
    /// that contains itself, even with other type arguments.</summary>
    [Fact]
    public void TestGrowingTypes()
    {
        AssertUnsupported(
            typeof(Growing<int>),
            $" of field Next.Next.Next.Next.Next.Next in '{typeof(Growing<int>)}': The type contains itself"
                + " with larger and larger type arguments.");
        AssertUnsupported(typeof(Tuple1<Growing<string>[]>), "with larger and larger type arguments.");
        AssertUnsupported(typeof(GrowingFirst<int>), "with larger and larger type arguments.");
        AssertUnsupported(typeof(GrowingArray<int>), "with larger and larger type arguments.");
        AssertUnsupported(typeof(GrowingList<int>), "with larger and larger type arguments.");

        // these types get smaller again
        Assert.IsType<PojoTypeInfo<Box<Box<Box<Box<Box<Box<Box<Box<int>>>>>>>>>>(
            TypeInformation.Of<Box<Box<Box<Box<Box<Box<Box<Box<int>>>>>>>>>());
        Assert.IsType<PojoTypeInfo<Box<Boxes>>>(TypeInformation.Of<Box<Boxes>>());
    }

    /// <summary>Java creates the type information, but its serializer cannot create objects.</summary>
    [Fact]
    public void TestTypesThatCannotBeInstantiated()
    {
        Type[] types =
        [
            typeof(IValue), typeof(AbstractValue), typeof(StructValue), typeof(ValueWithoutConstructor),
            typeof(AbstractTuple), typeof(TupleWithoutConstructor),
        ];
        foreach (Type type in types)
        {
            AssertUnsupported(
                type,
                $"type '{type}': The type has to be a class with a public parameterless constructor, and"
                    + " it must not be abstract.");
        }
    }

    [Fact]
    public void TestRow()
    {
        TypeInformation rowInfo = TypeExtractor.GetForObject(Row.Of("string", 15));
        Assert.Equal(new RowTypeInfo(BasicTypeInfo.StringTypeInfo, BasicTypeInfo.IntTypeInfo), rowInfo);
        Assert.Equal("Row(f0: String, f1: Int32)", rowInfo.ToString());

        // PORT NOTE: Java uses Kryo for the two others
        var e = Assert.Throws<InvalidTypesException>(() => TypeExtractor.GetForObject(Row.Of(1, null)));
        Assert.Equal(
            "Cannot create type information for the row, because its field at position 1 is null. Specify the"
                + " types of the fields, for example with Types.Row(Types.String, Types.Int).",
            e.Message);
        AssertUnsupported(
            typeof(Row),
            $"type '{typeof(Row)}': The type of a row does not contain those of its fields. Specify the types"
                + " of the fields, for example with Types.Row(Types.String, Types.Int).");
    }

    [Fact]
    public void TestRowFromObject()
    {
        Assert.Equal(new RowTypeInfo(), TypeExtractor.GetForObject(Row.Of()));

        // the values can be of any type, also rows
        Row row = Row.Of(
            Row.OfKind(RowKind.Delete, 1),
            new List<int> { 1 },
            new CustomTuple(),
            new Dictionary<string, long>(),
            Either.Left<string, int>("a"),
            new byte[] { 1 });
        var expected = new RowTypeInfo(
            new RowTypeInfo(BasicTypeInfo.IntTypeInfo),
            new NullableListTypeInfo<int>(BasicTypeInfo.IntTypeInfo),
            new TupleTypeInfo<CustomTuple>(BasicTypeInfo.StringTypeInfo, BasicTypeInfo.IntTypeInfo),
            new NullableMapTypeInfo<string, long>(BasicTypeInfo.StringTypeInfo, BasicTypeInfo.LongTypeInfo),
            new EitherTypeInfo<string, int>(BasicTypeInfo.StringTypeInfo, BasicTypeInfo.IntTypeInfo),
            PrimitiveArrayTypeInfo.BytePrimitiveArrayTypeInfo);
        Assert.Equal(expected, TypeExtractor.GetForObject(row));

        // a name-based row has no positions
        Assert.Equal(new RowTypeInfo(), TypeExtractor.GetForObject(Row.WithNames()));
        Row named = Row.WithNames();
        named["a"] = 1;
        Assert.Throws<ArgumentException>(() => TypeExtractor.GetForObject(named));

        // the type of the tuple does not contain the types of the row
        Assert.Throws<InvalidTypesException>(() => TypeExtractor.GetForObject(new Tuple1<Row>(row)));
        Assert.Throws<InvalidTypesException>(() => TypeExtractor.GetForObject(Row.Of(new Uri("urn:a"))));
    }

    [Fact]
    public void TestEither()
    {
        var expected =
            new EitherTypeInfo<string, bool>(BasicTypeInfo.StringTypeInfo, BasicTypeInfo.BooleanTypeInfo);
        AssertTypeInfo(expected);
        // PORT NOTE: in Java, an object does not contain the type of the other value
        Assert.Equal(expected, TypeExtractor.GetForObject(Either.Left<string, bool>("a")));
        Assert.Equal(expected, TypeExtractor.GetForObject(Either.Right<string, bool>(true)));

        AssertTypeInfo(
            new EitherTypeInfo<string, Tuple1<int>>(
                BasicTypeInfo.StringTypeInfo, new TupleTypeInfo<Tuple1<int>>(BasicTypeInfo.IntTypeInfo)));
        AssertTypeInfo(
            new EitherTypeInfo<Either<int, string>, MyEnum>(
                new EitherTypeInfo<int, string>(BasicTypeInfo.IntTypeInfo, BasicTypeInfo.StringTypeInfo),
                new EnumTypeInfo<MyEnum>()));
    }

    /// <summary>The values of these types are serialized as those of others.</summary>
    [Fact]
    public void TestEitherWithConvertedTypes()
    {
        TypeInformation<Either<int?, List<string>>> typeInfo =
            TypeExtractor.CreateTypeInfo<Either<int?, List<string>>>();
        TypeSerializer<Either<int?, List<string>>> serializer =
            typeInfo.CreateSerializer(new ExecutionConfig().SerializerConfig);

        foreach (Either<int?, List<string>> either in new[]
            {
                Either.Left<int?, List<string>>(5), Either.Right<int?, List<string>>(["a", "b"]),
            })
        {
            byte[] serialized = SerializerTestUtils.Write(serializer, either);
            Assert.Equal(either, SerializerTestUtils.Read(serializer, serialized));
            Assert.Equal(either, serializer.Copy(either));
        }
    }

    /// <summary>In Java, the message does not tell why a side has no type information.</summary>
    [Fact]
    public void TestEitherWithUnsupportedTypes()
    {
        AssertUnsupportedSide(
            "left",
            $"type '{typeof(Uri)}' of field TLeft in '{typeof(Either<Uri, int>)}': Only basic types",
            () => TypeExtractor.CreateTypeInfo<Either<Uri, int>>());
        AssertUnsupportedSide(
            "right",
            $"type '{typeof(Uri)}' of field F0.TRight in '{typeof(Tuple1<Either<string, Uri>>)}': Only basic",
            () => TypeExtractor.CreateTypeInfo<Tuple1<Either<string, Uri>>>());
        AssertUnsupportedSide(
            "right",
            $"type '{typeof(NodeWithEither)}' of field Next.TRight in '{typeof(NodeWithEither)}': The type"
                + " contains itself.",
            () => TypeExtractor.CreateTypeInfo<NodeWithEither>());
        AssertUnsupportedSide(
            "right",
            $"type '{typeof(Uri)}' of field TRight in '{typeof(Either<string, Uri>)}': Only basic types",
            () => TypeExtractor.GetForObject(Either.Left<string, Uri>("test")));

        static void AssertUnsupportedSide(string side, string reason, Func<object> createTypeInfo) =>
            Assert.StartsWith(
                "Type extraction is not possible on Either type as it does not contain information about the"
                    + $" '{side}' type. Cannot create type information for {reason}",
                Assert.Throws<InvalidTypesException>(createTypeInfo).Message);
    }

    /// <summary>A tuple class with additional data is a POJO, see
    /// <see cref="PojoTypeExtractionTest"/>. The members of this class only access the fields of the
    /// tuple, or are not meant to be serialized.</summary>
    [Fact]
    public void TestTupleWithOtherMembers() =>
        AssertTypeInfo(new TupleTypeInfo<TupleWithOtherMembers>(BasicTypeInfo.IntTypeInfo));

    [Fact]
    public void TestNull()
    {
        Assert.Throws<ArgumentNullException>(() => TypeExtractor.CreateTypeInfo(null!));
        Assert.Throws<ArgumentNullException>(() => TypeExtractor.GetForObject(null!));
    }

    // --------------------------------------------------------------------------------------------

    private static void AssertTypeInfo<T>(TypeInformation<T> expected)
    {
        Assert.Equal(expected, TypeInformation.Of<T>());
        Assert.Equal(expected, TypeExtractor.CreateTypeInfo<T>());
        Assert.Equal(expected, TypeExtractor.CreateTypeInfo(typeof(T)));
    }

    private static void AssertUnsupported(Type type, string expectedMessage)
    {
        var exception = Assert.Throws<InvalidTypesException>(() => TypeExtractor.CreateTypeInfo(type));
        Assert.StartsWith("Cannot create type information for type ", exception.Message);
        Assert.Contains(expectedMessage, exception.Message);
    }

    private sealed class CustomTuple : Tuple2<string, int>
    {
        public string? MyField1
        {
            get => F0;
            set => F0 = value;
        }

        public int MyField2 => F1;
    }

    public class CustomType
    {
        public string? MyField1;
        public int MyField2;
    }

    private enum MyEnum
    {
        One,
        Two,
    }

    private class LongKeyValue<V> : Tuple2<long, V>;

    private class ChainedOne<X, Y> : Tuple3<X, long, Y>;

    private class ChainedTwo<V> : ChainedOne<string, V>;

    private class ChainedThree : ChainedTwo<string>;

    private class ChainedFour : ChainedThree;

    private class SameTypeVariable<X> : Tuple2<X, X>;

    private class Nested<V, T> : Tuple2<V, Tuple2<T, T>>;

    private class Nested2<T> : Nested<T, Nested<int, T>>;

    private class OwnTuple<T> : Tuple
    {
        public T? F0 = default;

        public override int Arity { get; } = 1;

        public override TField? GetField<TField>(int pos)
            where TField : default => throw new NotSupportedException();

        public override void SetField<TField>(TField? value, int pos)
            where TField : default => throw new NotSupportedException();

        public override Tuple Copy() => throw new NotSupportedException();
    }

    private sealed class OwnTupleWithoutGenerics : Tuple
    {
        public int F0 = 0;

        public override int Arity => 1;

        public override T? GetField<T>(int pos)
            where T : default => throw new NotSupportedException();

        public override void SetField<T>(T? value, int pos)
            where T : default => throw new NotSupportedException();

        public override Tuple Copy() => throw new NotSupportedException();
    }

    private sealed class OwnTupleWithOtherField<T> : Tuple
    {
        public string F0 = "";

        public override int Arity => 1;

        public override TField? GetField<TField>(int pos)
            where TField : default => throw new NotSupportedException();

        public override void SetField<TField>(TField? value, int pos)
            where TField : default => throw new NotSupportedException();

        public override Tuple Copy() => throw new NotSupportedException();
    }

    private sealed class Node : Tuple2<int, Node>;

    public class NodeWithArray
    {
        public NodeWithArray[]? Children;
    }

    public class NodeWithEither
    {
        public Either<string, NodeWithEither>? Next;
    }

    public class NodeWithList
    {
        public List<NodeWithList>? Children;
    }

    public class PojoWithCollections<T>
    {
        public Dictionary<string, int>? MapVal;
        public List<string?>? ListVal;
        public ICollection<string>? CollectionVal;
        public ISet<string>? SetVal;
        public List<T>? GenericListVal;
    }

    public class Growing<T>
    {
        public Growing<Tuple1<T>>? Next;
        public T? Value;
    }

    /// <summary>The number of values doubles each time.</summary>
    public class GrowingFirst<T>
    {
        public T? Value;
        public GrowingFirst<Tuple2<T, T>>? Next;
    }

    public class GrowingArray<T>
    {
        public GrowingArray<T[]>? Next;
    }

    public class GrowingList<T>
    {
        public GrowingList<List<T>>? Next;
    }

    public class Box<T>
    {
        public T? Value;
    }

    public class Boxes
    {
        public Box<Tuple1<int>>? First;
        public Box<Tuple1<Tuple1<Box<int>>>>? Second;
    }

    private sealed class Parent : Tuple1<Child>;

    private sealed class Child : Tuple1<Parent>;

    private class CustomValue : IValue
    {
        public void Write(IDataOutputView output)
        {
        }

        public void Read(IDataInputView input)
        {
        }
    }

    private abstract class AbstractValue : CustomValue
    {
        public AbstractValue()
        {
        }
    }

    private sealed class ValueWithoutConstructor : CustomValue
    {
        private ValueWithoutConstructor()
        {
        }
    }

    private struct StructValue : IValue
    {
        public StructValue()
        {
        }

        public void Write(IDataOutputView output)
        {
        }

        public void Read(IDataInputView input)
        {
        }
    }

    private interface ITestable;

    /// <summary>Java has no counterpart of structs.</summary>
    public struct StructType
    {
        public int X;
    }

    private abstract class AbstractTuple : Tuple1<int>;

    private sealed class TupleWithoutConstructor : Tuple1<int>
    {
        private TupleWithoutConstructor()
        {
        }
    }

    private sealed class TupleWithOtherMembers : Tuple1<int>
    {
        public static readonly string Constant = "";

        [NonSerialized]
        public string TransientField = "";

        private string _privateField = "";

        [field: NonSerialized]
        public string TransientProperty { get; set; } = "";

        public int Alias
        {
            get => F0;
            set => F0 = value;
        }

        internal string InternalProperty { get; set; } = "";

        public string GetPrivateField() => _privateField;

        public void SetPrivateField(string value) => _privateField = value;
    }
}
