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
using FlinkNet.Api.TypeUtils.Runtime;
using FlinkNet.Core.Memory;
using FlinkNet.Tests.Api.Common.TypeUtils;
using FlinkNet.Types;
using FlinkNet.Util;
using Xunit;
using static FlinkNet.Tests.Api.TypeUtils.Runtime.GenericTestObjects;
using static FlinkNet.Tests.Api.TypeUtils.Runtime.TupleTestStrings;
using Tuple = FlinkNet.Api.Tuples.Tuple;

namespace FlinkNet.Tests.Api.TypeUtils.Runtime;

/// <summary>A test for the <see cref="Tuple0Serializer"/>.</summary>
public class Tuple0SerializerTest : SerializerTestBase<Tuple0>
{
    protected override TypeSerializer<Tuple0> CreateSerializer() => Tuple0Serializer.Instance;

    protected override int ExpectedLength => 1;

    protected override Tuple0[] GetTestData() => [Tuple0.Instance, Tuple0.Instance, Tuple0.Instance];

    [Fact]
    public void TestSerializedFormat()
    {
        var output = new DataOutputSerializer(16);

        Tuple0Serializer.Instance.Serialize(Tuple0.Instance, output);

        Assert.Equal(new byte[] { 42 }, output.GetCopyOfBuffer());
        Assert.Throws<ArgumentNullException>(() => Tuple0Serializer.Instance.Serialize(null!, output));
    }

    /// <summary>There is no other serializer for Tuple0. One without the marker byte would have a
    /// different format, although it is a serializer for the same fields.</summary>
    [Fact]
    public void TestForFields() =>
        Assert.Same(Tuple0Serializer.Instance, TupleSerializer<Tuple0>.ForFields());

    [Fact]
    public void TestReuse()
    {
        var reuse = new Tuple0();
        var input = new DataInputDeserializer([42, 7]);

        Assert.Same(reuse, Tuple0Serializer.Instance.Deserialize(reuse, input));
        Assert.Equal(7, input.ReadByte());
        Assert.Same(reuse, Tuple0Serializer.Instance.Copy(Tuple0.Instance, reuse));
    }
}

/// <summary>A test for the <see cref="TupleSerializer{T}"/> with two fields.</summary>
public class Tuple2SerializerTest : SerializerTestBase<Tuple2<int, string>>
{
    protected override TypeSerializer<Tuple2<int, string>> CreateSerializer() =>
        TupleSerializer<Tuple2<int, string>>.ForFields(
            IntSerializer.Instance, StringSerializer.Instance);

    protected override int ExpectedLength => -1;

    protected override Tuple2<int, string>[] GetTestData() =>
    [
        new Tuple2<int, string>(42, "hello"),
        new Tuple2<int, string>(0, ""),
        new Tuple2<int, string>(int.MinValue, "中文测试"),
        new Tuple2<int, string>(int.MaxValue, new string('x', 300)),
    ];
}

/// <summary>A test for the <see cref="TupleSerializer{T}"/> with three fixed-length fields.</summary>
public class Tuple3SerializerTest : SerializerTestBase<Tuple3<bool, long, double>>
{
    protected override TypeSerializer<Tuple3<bool, long, double>> CreateSerializer() =>
        TupleSerializer<Tuple3<bool, long, double>>.ForFields(
            BooleanSerializer.Instance, LongSerializer.Instance, DoubleSerializer.Instance);

    // all fields are fixed-length, so the tuple is fixed-length too (1 + 8 + 8)
    protected override int ExpectedLength => 17;

    protected override Tuple3<bool, long, double>[] GetTestData() =>
    [
        new Tuple3<bool, long, double>(true, 1L, 2.0),
        new Tuple3<bool, long, double>(false, long.MinValue, double.NaN),
        new Tuple3<bool, long, double>(true, long.MaxValue, double.NegativeInfinity),
    ];
}

/// <summary>Tests the serializers that the type information of the tuples creates.</summary>
public abstract class DetectedTupleSerializerTestBase<T>(int expectedLength, params T[] instances)
    : SerializerTestBase<T>
    where T : Tuple, new()
{
    protected override TypeSerializer<T> CreateSerializer() =>
        Assert.IsType<TupleSerializer<T>>(
            TypeInformation.Of<T>().CreateSerializer(new SerializerConfigImpl()));

    protected override int ExpectedLength => expectedLength;

    protected override T[] GetTestData() => instances;

    /// <summary>Compares the elements of arrays, too.</summary>
    protected override bool DeepEquals(T expected, T actual)
    {
        for (int i = 0; i < expected.Arity; i++)
        {
            Assert.Equal(expected.GetField<object>(i), actual.GetField<object>(i));
        }
        return true;
    }
}

/// <inheritdoc/>
public class Tuple1IntTest() : DetectedTupleSerializerTestBase<Tuple1<int>>(
    4, new(42), new(1), new(0), new(-1), new(int.MaxValue), new(int.MinValue));

/// <inheritdoc/>
public class Tuple1StringTest() : DetectedTupleSerializerTestBase<Tuple1<string>>(
    -1,
    new(RandomString(10, 100)),
    new("abc"),
    new(""),
    new(RandomString(30, 170)),
    new(RandomString(15, 50)),
    new(""));

/// <inheritdoc/>
public class Tuple1StringArrayTest() : DetectedTupleSerializerTestBase<Tuple1<string[]>>(
    -1, new(ShortStrings()), new(LongStrings()));

/// <inheritdoc/>
public class Tuple2StringDoubleTest() : DetectedTupleSerializerTestBase<Tuple2<string, double>>(
    -1,
    new(RandomString(10, 100), 0.7310),
    new(RandomString(10, 100), 0.2407),
    new(RandomString(10, 100), 0.6374),
    new("", 0.5504),
    new(RandomString(10, 100), 0.5975),
    new(RandomString(10, 100), 0.3332));

/// <inheritdoc/>
public class Tuple2StringStringArrayTest() : DetectedTupleSerializerTestBase<Tuple2<string, string[]>>(
    -1,
    new(RandomString(30, 170), ShortStrings()),
    new(RandomString(30, 170), LongStrings()),
    new(RandomString(30, 170), ShortStrings()),
    new(RandomString(30, 170), LongStrings()),
    new(RandomString(30, 170), LongStrings()));

/// <inheritdoc/>
public class Tuple5CustomObjectsTest()
    : DetectedTupleSerializerTestBase<
        Tuple5<SimpleTypes, Book, ComplexNestedObject1, BookAuthor, ComplexNestedObject2>>(
        -1, CreateTuples())
{
    private static Tuple5<SimpleTypes, Book, ComplexNestedObject1, BookAuthor, ComplexNestedObject2>[]
        CreateTuples()
    {
        SimpleTypes[] simple = [new(), .. CreateSimpleTypes(6)];
        ComplexNestedObject1[] o = [new(5626435), new(76923), new(-1100), new(0), new(44)];
        ComplexNestedObject2[] co = [.. CreateNestedObjects(3), new()];
        Book[] books =
        [
            new(976243875L, "The Serialization Odysse", 42),
            new(0L, "Debugging byte streams", 1337),
            new(-1L, "Low level interfaces", 0xC0FFEE),
            new(long.MaxValue, "The joy of bits and bytes", 0xDEADBEEF),
            new(long.MinValue, "Winnign a prize for creative test strings", 0xBADF00),
            new(-2L, "Distributed Systems", unchecked((long)0xABCDEF0123456789L)),
        ];
        var ba1 = new BookAuthor(976243875L, ["A", "B", "C", "D", "E"], "Arno Nym");
        var ba2 = new BookAuthor(987654321L, [], "The Saurus");

        return
        [
            new(simple[0], books[0], o[0], ba1, co[0]),
            new(simple[1], books[1], o[1], ba2, co[3]),
            new(simple[2], books[2], o[2], ba1, co[1]),
            new(simple[3], books[1], o[3], ba1, co[2]),
            new(simple[4], books[3], o[4], ba2, co[2]),
            new(simple[5], books[4], o[0], ba2, co[2]),
            new(simple[6], books[5], o[3], ba1, co[3]),
        ];
    }
}

/// <summary>The strings in the tuples.</summary>
internal static class TupleTestStrings
{
    public static string RandomString(int minLength, int maxLength) =>
        StringUtils.GetRandomString(new Random(minLength + maxLength), minLength, maxLength);

    public static string[] ShortStrings() =>
    [
        "abc",
        "",
        RandomString(10, 100),
        RandomString(15, 50),
        RandomString(30, 170),
        RandomString(14, 15),
        "",
    ];

    public static string[] LongStrings() =>
    [
        "foo",
        "",
        RandomString(10, 100),
        RandomString(1000, 5000),
        RandomString(30000, 35000),
        RandomString(100 * 1024, 105 * 1024),
        "bar",
    ];
}

/// <summary>Additional shape checks for the tuple serializer.</summary>
public class TupleSerializerShapeTest
{
    [Fact]
    public void TestArityMismatchIsRejected()
    {
        Assert.Throws<ArgumentException>(
            () => TupleSerializer<Tuple2<int, string>>.ForFields(IntSerializer.Instance));
    }

    [Fact]
    public void TestEqualityComposesFromFieldSerializers()
    {
        var a = TupleSerializer<Tuple2<int, string>>.ForFields(
            IntSerializer.Instance, StringSerializer.Instance);
        var b = TupleSerializer<Tuple2<int, string>>.ForFields(
            IntSerializer.Instance, StringSerializer.Instance);
        var c = TupleSerializer<Tuple2<int, string>>.ForFields(
            IntSerializer.Instance, IntSerializer.Instance);

        Assert.Equal(a, b);
        Assert.Equal(a.GetHashCode(), b.GetHashCode());
        Assert.NotEqual(a, c);
    }

    [Fact]
    public void TestStatelessDuplicateReturnsSameInstance()
    {
        var serializer = TupleSerializer<Tuple2<int, string>>.ForFields(
            IntSerializer.Instance, StringSerializer.Instance);
        Assert.Same(serializer, serializer.Duplicate());
    }

    /// <summary>Stateful serializers must not be shared between threads, so a duplicate has its
    /// own.</summary>
    [Fact]
    public void TestDuplicateOfStatefulFieldSerializers()
    {
        var serializer = TupleSerializer<Tuple2<int, StringValue>>.ForFields(
            IntSerializer.Instance, new ValueSerializer<StringValue>());

        TupleSerializer<Tuple2<int, StringValue>> duplicate = serializer.Duplicate();

        Assert.Equal(serializer, duplicate);
        Assert.NotSame(serializer, duplicate);
        Assert.Same(serializer.FieldSerializers[0], duplicate.FieldSerializers[0]);
        Assert.NotSame(serializer.FieldSerializers[1], duplicate.FieldSerializers[1]);
    }

    /// <summary>A copy does not share its mutable fields with the original, also in nested
    /// tuples.</summary>
    [Fact]
    public void TestCopyOfMutableFields()
    {
        var inner = TupleSerializer<Tuple2<IntValue, string>>.ForFields(
            IntValueSerializer.Instance, StringSerializer.Instance);
        var serializer = TupleSerializer<Tuple2<Tuple2<IntValue, string>, long>>.ForFields(
            inner, LongSerializer.Instance);
        var source = Tuple2.Of(Tuple2.Of(new IntValue(5), "five"), 5L);

        Tuple2<Tuple2<IntValue, string>, long> copy = serializer.Copy(source);

        Assert.Equal(source, copy);
        Assert.NotSame(source, copy);
        Assert.NotSame(source.F0, copy.F0);
        Assert.NotSame(source.F0!.F0, copy.F0!.F0);
    }

    /// <summary>A deep copy of a tuple with a list field is a new list with equal elements, so
    /// it must equal its source, as in Java, where list fields compare structurally.</summary>
    [Fact]
    public void TestCopyOfCollectionFieldEqualsSource()
    {
        var serializer = TupleSerializer<Tuple2<IList<int>, string>>.ForFields(
            new ListSerializer<int>(IntSerializer.Instance), StringSerializer.Instance);
        var source = Tuple2.Of<IList<int>, string>(new List<int> { 1, 2, 3 }, "x");

        Tuple2<IList<int>, string> copy = serializer.Copy(source);

        Assert.NotSame(source.F0, copy.F0);
        Assert.Equal(source, copy);
        Assert.Equal(source.GetHashCode(), copy.GetHashCode());
    }

    /// <summary>Copying a tuple keeps its nulls, also those of fields whose serializer is for a
    /// type without null (<c>int?</c> with an <see cref="IntSerializer"/>).</summary>
    [Fact]
    public void TestCopyOfNulls()
    {
        var inner = TupleSerializer<Tuple2<int?, string>>.ForFields(
            IntSerializer.Instance, StringSerializer.Instance);
        var outer = TupleSerializer<Tuple2<Tuple2<int?, string>, long>>.ForFields(
            inner, LongSerializer.Instance);

        Assert.Null(inner.Copy(null!));
        Assert.Null(inner.Copy(null!, new Tuple2<int?, string>(1, "a")));

        var nullFields = new Tuple2<int?, string>(null, null);
        Assert.Equal(nullFields, inner.Copy(nullFields));
        Assert.Equal(nullFields, inner.Copy(nullFields, new Tuple2<int?, string>(1, "a")));

        var nullTuple = new Tuple2<Tuple2<int?, string>, long>(null, 2L);
        Assert.Equal(nullTuple, outer.Copy(nullTuple));

        // in Java, this null becomes the empty tuple of the reused tuple
        var tuple0 = TupleSerializer<Tuple1<Tuple0>>.ForFields(Tuple0Serializer.Instance);
        Assert.Null(tuple0.Copy(new Tuple1<Tuple0>(null), new Tuple1<Tuple0>(Tuple0.Instance)).F0);
    }

    [Fact]
    public void TestNullFieldCannotBeSerialized()
    {
        var inner = TupleSerializer<Tuple2<string, int?>>.ForFields(
            StringSerializer.Instance, IntSerializer.Instance);
        var outer = TupleSerializer<Tuple3<long, string, Tuple2<string, int?>>>.ForFields(
            LongSerializer.Instance, StringSerializer.Instance, inner);
        var output = new DataOutputSerializer(16);

        var nullValue = Assert.Throws<NullFieldException>(
            () => inner.Serialize(new Tuple2<string, int?>("a", null), output));
        Assert.Equal(1, nullValue.FieldPos);
        Assert.NotNull(nullValue.InnerException);

        var nullTuple = Assert.Throws<NullFieldException>(
            () => outer.Serialize(new Tuple3<long, string, Tuple2<string, int?>>(1L, "a", null), output));
        Assert.Equal(2, nullTuple.FieldPos);

        // a null record is a mistake of the caller, not a null field
        Assert.Throws<ArgumentNullException>(() => inner.Serialize(null!, output));

        var nullTuple0 = Assert.Throws<NullFieldException>(
            () => TupleSerializer<Tuple1<Tuple0>>.ForFields(Tuple0Serializer.Instance)
                .Serialize(new Tuple1<Tuple0>(null), output));
        Assert.Equal(0, nullTuple0.FieldPos);

        // the position in the innermost tuple
        var nested = Assert.Throws<NullFieldException>(
            () => outer.Serialize(new(1L, "a", new Tuple2<string, int?>("b", null)), output));
        Assert.Equal(1, nested.FieldPos);
    }

    /// <summary>The mutable fields of a reused tuple are reused as well, also in nested
    /// tuples.</summary>
    [Fact]
    public void TestFieldsOfAReusedTupleAreReused()
    {
        var inner = TupleSerializer<Tuple2<IntValue, string>>.ForFields(
            IntValueSerializer.Instance, StringSerializer.Instance);
        var serializer = TupleSerializer<Tuple2<Tuple2<IntValue, string>, long>>.ForFields(
            inner, LongSerializer.Instance);
        var source = Tuple2.Of(Tuple2.Of(new IntValue(5), "five"), 5L);
        var output = new DataOutputSerializer(16);
        serializer.Serialize(source, output);

        AssertReused(reuse => serializer.Copy(source, reuse));
        AssertReused(reuse =>
            serializer.Deserialize(reuse, new DataInputDeserializer(output.GetCopyOfBuffer())));

        void AssertReused(
            Func<Tuple2<Tuple2<IntValue, string>, long>, Tuple2<Tuple2<IntValue, string>, long>> operation)
        {
            Tuple2<Tuple2<IntValue, string>, long> reuse = Tuple2.Of(Tuple2.Of(new IntValue(1), "one"), 1L);
            Tuple2<IntValue, string>? nested = reuse.F0;
            IntValue? value = nested!.F0;

            Tuple2<Tuple2<IntValue, string>, long> result = operation(reuse);

            Assert.Equal(source, result);
            Assert.Same(reuse, result);
            Assert.Same(nested, result.F0);
            Assert.Same(value, result.F0!.F0);
            Assert.NotSame(source.F0!.F0, value);
        }
    }

    /// <summary>A tuple without field values, such as a new one, can be reused too.</summary>
    [Fact]
    public void TestReuseOfATupleWithNullFields()
    {
        var serializer = TupleSerializer<Tuple1<IntValue>>.ForFields(IntValueSerializer.Instance);
        var source = Tuple1.Of(new IntValue(5));

        Tuple1<IntValue> copy = serializer.Copy(source, new Tuple1<IntValue>());
        Assert.Equal(source, copy);
        Assert.NotSame(source.F0, copy.F0);

        Assert.Equal(
            source,
            serializer.Deserialize(new Tuple1<IntValue>(), new DataInputDeserializer([0, 0, 0, 5])));
    }
}
