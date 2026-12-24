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
using FlinkNet.Api.Tuples;
using FlinkNet.Api.TypeUtils;
using FlinkNet.Api.TypeUtils.Runtime;
using FlinkNet.Configuration;
using FlinkNet.Tests.Api.Common.TypeUtils;
using FlinkNet.Types;
using Xunit;

namespace FlinkNet.Tests.Api.TypeUtils;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>Test for <see cref="PojoTypeInfo{T}"/>.</summary>
public class PojoTypeInfoTest : TypeInformationTestBase
{
    protected override TypeInformation[] GetTestData() =>
    [
        TypeInformation.Of<TestPojo>(),
        TypeInformation.Of<AlternatePojo>(),
        TypeInformation.Of<PrimitivePojo>(),
        TypeInformation.Of<UnderscorePojo>(),
        TypeInformation.Of<NestedPojo>(),
        // some of the fields
        CreateTypeInfo<TestPojo>(("SomeInt", BasicTypeInfo.IntTypeInfo)),
        // other type information for a field
        CreateTypeInfo<Subclass>(("SomeObject", BasicTypeInfo.IntTypeInfo)),
        CreateTypeInfo<Subclass>(("SomeObject", BasicTypeInfo.LongTypeInfo)),
    ];

    [Fact]
    public void TestProperties()
    {
        var info = Assert.IsType<PojoTypeInfo<NestedPojo>>(TypeInformation.Of<NestedPojo>());

        Assert.False(info.IsTupleType);
        Assert.False(info.IsBasicType);
        Assert.True(info.IsKeyType);
        Assert.False(info.IsSortKeyType);
        Assert.False(info.HasDeterministicFieldOrder);
        Assert.Equal(typeof(NestedPojo), info.TypeClass);
        Assert.Equal(3, info.Arity);
        Assert.Equal(4, info.TotalFields);
        Assert.Equal(
            $"PojoType<{typeof(NestedPojo)}, fields = [Inner: PojoType<{typeof(PrimitivePojo)}, fields ="
                + " [SomeInt: Int32]>, Pair: Tuple2<Int64, ValueType<IntValue>>, Text: String]>",
            info.ToString());

        Assert.Equal(new[] { "Inner", "Pair", "Text" }, info.GetFieldNames());
        Assert.Equal(2, info.GetFieldIndex("Text"));
        Assert.Equal(-1, info.GetFieldIndex("text"));
        Assert.True(info.HasField("Pair"));
        Assert.False(info.HasField("Pair.f0"));

        // a POJO with a field that cannot be a key cannot be a key either
        Assert.False(TypeInformation.Of<PojoWithoutKey>().IsKeyType);
    }

    /// <summary>The order of the fields in a class is not defined, so they are sorted by name.</summary>
    [Fact]
    public void TestFieldsAreSorted()
    {
        PojoTypeInfo<SortedPojo> info = CreateTypeInfo<SortedPojo>(
            ("b", BasicTypeInfo.IntTypeInfo),
            ("_c", BasicTypeInfo.IntTypeInfo),
            ("B", BasicTypeInfo.IntTypeInfo),
            ("a", BasicTypeInfo.IntTypeInfo));

        // as in Java, independent of the culture
        Assert.Equal(new[] { "B", "_c", "a", "b" }, info.GetFieldNames());
        Assert.Equal(TypeInformation.Of<SortedPojo>(), info);
        Assert.Equal(TypeInformation.Of<SortedPojo>().GetHashCode(), info.GetHashCode());
    }

    [Fact]
    public void TestLaterChangesOfTheGivenArrayDoNotMatter()
    {
        PojoField[] fields = [CreateField<PrimitivePojo>("SomeInt", BasicTypeInfo.IntTypeInfo)];
        var info = new PojoTypeInfo<PrimitivePojo>(fields);
        fields[0] = null!;
        Assert.Equal(TypeInformation.Of<PrimitivePojo>(), info);
    }

    [Fact]
    public void TestGetFlatFields()
    {
        var info = (PojoTypeInfo<NestedPojo>)TypeInformation.Of<NestedPojo>();

        AssertFlatFields("*", (10, "Int32"), (11, "Int64"), (12, "ValueType<IntValue>"), (13, "String"));
        AssertFlatFields("Inner", (10, "Int32"));
        AssertFlatFields("Inner.SomeInt", (10, "Int32"));
        AssertFlatFields("Pair", (11, "Int64"), (12, "ValueType<IntValue>"));
        AssertFlatFields("Pair.f1", (12, "ValueType<IntValue>"));
        AssertFlatFields("Text", (13, "String"));

        // the wildcard also returns the names of the fields that are not composite
        Assert.Equal(
            "NamedFlatFieldDescriptor [name=Text position=3 typeInfo=String]",
            info.GetFlatFields("*")[^1].ToString());

        void AssertFlatFields(string expression, params (int, string)[] expected)
        {
            var fields = new List<FlatFieldDescriptor>();
            info.GetFlatFields(expression, 10, fields);
            Assert.Equal(expected, fields.Select(field => (field.Position, field.Type.ToString())));
        }
    }

    [Fact]
    public void TestGetTypeAt()
    {
        var info = (PojoTypeInfo<NestedPojo>)TypeInformation.Of<NestedPojo>();

        Assert.Equal(TypeInformation.Of<PrimitivePojo>(), info.GetTypeAt("Inner"));
        Assert.Equal(BasicTypeInfo.IntTypeInfo, info.GetTypeAt("Inner.SomeInt"));
        Assert.Equal(ValueTypeInfo.IntValueTypeInfo, info.GetTypeAt("Pair.f1"));
        Assert.Equal(BasicTypeInfo.StringTypeInfo, info.GetTypeAt(2));
        Assert.Throws<IndexOutOfRangeException>(() => info.GetTypeAt(3));
        Assert.Throws<IndexOutOfRangeException>(() => info.GetPojoFieldAt(-1));
    }

    [Fact]
    public void TestInvalidFieldExpressions()
    {
        var info = (PojoTypeInfo<NestedPojo>)TypeInformation.Of<NestedPojo>();

        AssertInvalid("Other", $"Unable to find field \"Other\" in type {info}.");
        AssertInvalid("text", $"Unable to find field \"text\" in type {info}.");
        AssertInvalid("Text.f0", "Nested field expression \"f0\" not possible on atomic type String.");
        AssertInvalid(
            "Inner.Other", $"Unable to find field \"Other\" in type {TypeInformation.Of<PrimitivePojo>()}.");
        foreach (string expression in new[]
        {
            "", " ", "0", "-", "Text.", ".Text", "Text-", "Text\n", "**",
            // these characters end a line
            "Text.a\n", "Text.a\rb", "Text.\u0085", "Text.\u2028", "Text.\u2029",
        })
        {
            Assert.Equal(
                $"Invalid POJO field reference \"{expression}\".",
                Assert.Throws<InvalidFieldReferenceException>(() => info.GetFlatFields(expression)).Message);
        }

        Assert.Equal(
            "Invalid format of POJO field expression \"0\".",
            Assert.Throws<InvalidFieldReferenceException>(() => info.GetTypeAt("0")).Message);
        foreach (string expression in new[] { "*", "*.Text", "_." })
        {
            Assert.Equal(
                "Wildcard expressions are not allowed here.",
                Assert.Throws<InvalidFieldReferenceException>(() => info.GetTypeAt(expression)).Message);
        }

        void AssertInvalid(string expression, string message)
        {
            Assert.Equal(
                message,
                Assert.Throws<InvalidFieldReferenceException>(() => info.GetFlatFields(expression)).Message);
            Assert.Equal(
                message,
                Assert.Throws<InvalidFieldReferenceException>(() => info.GetTypeAt(expression)).Message);
        }
    }

    [Fact]
    public void TestInvalidFields()
    {
        PojoField someInt = CreateField<TestPojo>("SomeInt", BasicTypeInfo.IntTypeInfo);

        AssertInvalid<PrivatePojo>($"POJO {typeof(PrivatePojo)} is not public");
        AssertInvalid<AlternatePojo>($"'SomeInt' is not a field of {typeof(AlternatePojo)}.", someInt);
        AssertInvalid<TestPojo>(
            $"{typeof(TestPojo)} has more than one field with the name 'SomeInt'.", someInt, someInt);
        AssertInvalid<TestPojo>(
            $"'StaticInt' is not a field of {typeof(TestPojo)}.",
            new PojoField(typeof(TestPojo).GetField("StaticInt")!, BasicTypeInfo.IntTypeInfo));
        AssertInvalid<TestPojo>(
            "The field 'SomeInt' is of type System.Int32, but its type information is for System.Int64.",
            CreateField<TestPojo>("SomeInt", BasicTypeInfo.LongTypeInfo));
        AssertInvalid<PojoWithCollection>(
            $"The field 'List' is of type {typeof(IReadOnlyList<int>)}, but its type information is for"
                + $" {typeof(ISet<int>)}.",
            CreateField<PojoWithCollection>("List", new SetTypeInfo<int>()));
        Assert.Throws<ArgumentNullException>(() => new PojoTypeInfo<TestPojo>(null!));

        static void AssertInvalid<T>(string message, params PojoField[] fields)
            where T : class =>
            Assert.Equal(
                message, Assert.Throws<ArgumentException>(() => new PojoTypeInfo<T>(fields)).Message);
    }

    /// <summary>The type information of a list is for <c>IList&lt;T&gt;</c>, as <c>List</c> is an interface
    /// in Java. A field does not have to be of this type.</summary>
    [Fact]
    public void TestTypeInformationOfInterfaces()
    {
        TypeSerializer<PojoWithCollection> serializer =
            CreateTypeInfo<PojoWithCollection>(("List", new ListTypeInfo<int>()))
                .CreateSerializer(new SerializerConfigImpl());
        var pojo = new PojoWithCollection { List = [1, 2] };

        Assert.Equal([1, 2], serializer.Copy(pojo).List);
        Assert.Equal(
            [1, 2], SerializerTestUtils.Read(serializer, SerializerTestUtils.Write(serializer, pojo)).List);
    }

    [Fact]
    public void TestPojoField()
    {
        PojoField field = CreateField<TestPojo>("AString", BasicTypeInfo.StringTypeInfo);

        Assert.Equal("AString", field.Name);
        Assert.Equal("_aString", field.Field.Name);
        Assert.Equal(BasicTypeInfo.StringTypeInfo, field.TypeInformation);
        Assert.Equal($"PojoField {typeof(TestPojo)}.AString (String)", field.ToString());

        // the class that the field was looked up in does not matter
        PojoField inherited = CreateField<Subclass>("SomeObject", BasicTypeInfo.IntTypeInfo);
        var declared = new PojoField(typeof(BaseClass).GetField("SomeObject")!, BasicTypeInfo.IntTypeInfo);
        Assert.Equal(declared, inherited);
        Assert.Equal(declared.GetHashCode(), inherited.GetHashCode());
        Assert.NotEqual(declared, CreateField<Subclass>("SomeObject", BasicTypeInfo.LongTypeInfo));
        Assert.NotEqual(declared, field);
        Assert.NotEqual(
            CreateField<SortedPojo>("a", BasicTypeInfo.IntTypeInfo),
            CreateField<SortedPojo>("b", BasicTypeInfo.IntTypeInfo));

        Assert.Throws<ArgumentNullException>(() => new PojoField(null!, BasicTypeInfo.IntTypeInfo));
        Assert.Throws<ArgumentNullException>(() => new PojoField(field.Field, null!));
    }

    /// <summary>There is neither Kryo nor Avro, so the options for them have no effect.</summary>
    [Fact]
    public void TestCreateSerializer()
    {
        var configuration = new Configuration();
        configuration.Set(PipelineOptions.ForceKryo, true);
        configuration.Set(PipelineOptions.ForceAvro, true);
        TypeInformation<TestPojo> info = TypeInformation.Of<TestPojo>();

        TypeSerializer<TestPojo> serializer = info.CreateSerializer(new SerializerConfigImpl());
        Assert.IsType<PojoSerializer<TestPojo>>(serializer);
        Assert.Equal(serializer, info.CreateSerializer(new SerializerConfigImpl(configuration)));
    }

    [Fact]
    public void TestCreateComparator()
    {
        var info = (PojoTypeInfo<PrimitivePojo>)TypeInformation.Of<PrimitivePojo>();
        TypeComparator<PrimitivePojo> comparator =
            info.CreateComparator([5], [false], 5, new ExecutionConfig());
        Assert.IsType<PojoComparator<PrimitivePojo>>(comparator);
        Assert.True(comparator.Compare(new() { SomeInt = 1 }, new() { SomeInt = 2 }) > 0);

        Assert.Equal(
            "No keys were defined for the PojoTypeComparatorBuilder.",
            Assert.Throws<InvalidOperationException>(
                () => info.CreateComparator([], [], 0, new ExecutionConfig())).Message);
        Assert.Throws<ArgumentException>(
            () => info.CreateComparator([1], [true], 0, new ExecutionConfig()));
    }

    // --------------------------------------------------------------------------------------------

    private static PojoField CreateField<T>(string name, TypeInformation type) =>
        new(TypeExtractor.GetDeclaredField(typeof(T), name)!, type);

    private static PojoTypeInfo<T> CreateTypeInfo<T>(params (string Name, TypeInformation Type)[] fields)
        where T : class =>
        new(Array.ConvertAll(fields, field => CreateField<T>(field.Name, field.Type)));

    public sealed class TestPojo
    {
        public static int StaticInt;

        public int SomeInt;

        private string? _aString;

        public double? SomeDouble;

        public string? AString
        {
            get => _aString;
            set => _aString = value;
        }
    }

    public sealed class AlternatePojo
    {
        public int SomeInt;

        private string? _aString;

        public double? SomeDouble;

        public string? AString
        {
            get => _aString;
            set => _aString = value;
        }
    }

    public sealed class PrimitivePojo
    {
        private int _someInt;

        public int SomeInt
        {
            get => _someInt;
            set => _someInt = value;
        }
    }

    public sealed class UnderscorePojo
    {
        private int some_int;

        public int SomeInt
        {
            get => some_int;
            set => some_int = value;
        }
    }

    public class NestedPojo
    {
        public PrimitivePojo? Inner { get; set; }

        public Tuple2<long, IntValue>? Pair { get; set; }

        public string? Text { get; set; }
    }

    public class SortedPojo
    {
        public int a;

        public int B;

        public int _c;

        public int b;
    }

    public class PojoWithoutKey
    {
        public int Id;

        public TupleTypeInfoTest.NotComparable? Value;
    }

    public class PojoWithCollection
    {
        public IReadOnlyList<int>? List;
    }

    public class BaseClass
    {
        public object? SomeObject;
    }

    public sealed class Subclass : BaseClass;

    private sealed class PrivatePojo;
}
