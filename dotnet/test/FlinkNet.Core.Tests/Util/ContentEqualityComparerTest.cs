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
using System.Globalization;
using System.Numerics;
using FlinkNet.Api.Common.Functions;
using FlinkNet.Api.Common.Serialization;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Api.Tuples;
using FlinkNet.Api.TypeUtils;
using FlinkNet.Core.Memory;
using FlinkNet.Types;
using FlinkNet.Util;
using Xunit;
using InvalidProgramException = FlinkNet.Api.Common.InvalidProgramException;

namespace FlinkNet.Tests.Util;

using Types = FlinkNet.Api.Common.TypeInfo.Types;

/// <summary>
/// Tests for the <see cref="ContentEqualityComparer{T}"/>.
///
/// <para>Not in Java. The expected hash codes are fixed numbers, since they have to be the same in every
/// process. If one of them changes, Flink no longer finds the state of existing jobs.</para>
/// </summary>
public class ContentEqualityComparerTest
{
    /// <summary>The numbers are the results of <c>hashCode</c> in Java.</summary>
    [Fact]
    public void TestHashCodesAreThoseOfJava()
    {
        AssertHashCode(-1581185937, "customer 1");
        AssertHashCode(2033247149, "Zürich €😀");
        AssertHashCode(0, "");
        AssertHashCode(1231, true);
        AssertHashCode(1237, false);
        AssertHashCode(252, 'ü');
        AssertHashCode(-1, (sbyte)-1);
        AssertHashCode(-300, (short)-300);
        AssertHashCode(42, 42);
        AssertHashCode(-7, -7);
        AssertHashCode(259, (1L << 40) + 3);
        AssertHashCode(6, -7L);
        AssertHashCode(1069547520, 1.5f);
        AssertHashCode(1073217536, 1.5);
        AssertHashCode(0, 0.0);
        AssertHashCode(int.MinValue, -0.0);
        AssertHashCode(2146959360, double.NaN);
        AssertHashCode(
            -1915528825, BigInteger.Parse("-123456789012345678901234567890", CultureInfo.InvariantCulture));
        AssertHashCode(3876, 12.5m);
        AssertHashCode(3876, 12.500m);
        AssertHashCode(4150046, new DateOnly(2026, 12, 30));
        AssertHashCode(560610736, new TimeOnly(13, 45, 30).Add(new TimeSpan(1234567)));
        AssertHashCode(559247022, new DateTime(2026, 12, 30, 13, 45, 30).AddTicks(1234567));
        AssertHashCode(
            -495004562, new DateTimeOffset(
                2026, 12, 30, 14, 45, 30, TimeSpan.FromHours(1)).AddTicks(1234567));
        AssertHashCode(-269803775, TimeSpan.FromMilliseconds(-1500));
        AssertHashCode(593484, new Guid("0f8fad5b-d9cb-469f-a165-70867728950e"));

        AssertHashCode(0, Tuple0.Instance);
        AssertHashCode(-1581185937, Tuple1.Of("customer 1"));
        AssertHashCode(-1772123784, Tuple2.Of("customer 1", 7L));
        AssertHashCode(7, new Tuple2<string?, long>(null, 7L));
        AssertHashCode(93346, Tuple2.Of(Tuple2.Of("a", 1), "b"));
        AssertHashCode(-320062458, Tuple12.Of(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11));

        AssertHashCode(898798087, Row.Of("customer 1", 7, null));
        AssertHashCode(-1772121738, Row.OfKind(RowKind.Delete, "customer 1", 7));
        AssertHashCode(
            2095296,
            Row.Of(new List<int> { 1, 2 }, new[] { "a", "b" }, new Dictionary<string, int> { ["a"] = 1 }));

        AssertHashCode(-1581185937, Either.Left<string, long>("customer 1"));
        AssertHashCode(7, Either.Right<string, long>(7L));
        AssertHashCode(-1581185937, new StringValue("customer 1"));
        AssertHashCode<int?>(42, 42);
        AssertHashCode(42, new IntValue(42));
        AssertHashCode(302, new LongValue((1L << 40) + 3));

        AssertHashCode(126046, new List<string?> { "a", "b", null });
        AssertHashCode(1, new List<string>());
        AssertHashCode(192, new Dictionary<string, int> { ["a"] = 1, ["b"] = 2 });
        AssertHashCode(195, new HashSet<string> { "a", "b" });
    }

    [Fact]
    public void TestHashCodesOfOtherTypes()
    {
        AssertHashCode(200, (byte)200);
        AssertHashCode(60000, (ushort)60000);
        AssertHashCode(-1, uint.MaxValue);
        AssertHashCode(0, ulong.MaxValue);

        // like a list with these elements
        AssertHashCode(994, new[] { 1, 2 });
        AssertHashCode(
            2000064,
            Row.Of(new List<int> { 1, 2 }, new[] { 1, 2 }, new Dictionary<string, int> { ["a"] = 1 }));

        // (31 * (31 * Id + Name)) + Customer, by the length of the names and then in alphabetical order
        const int idAndName = (31 * 5) + 97;
        AssertHashCode((31 * idAndName) - 1581185937, new Order("a", "customer 1", 5));
        AssertHashCode((31 * ((31 * 5) + 0)) - 1581185937, new Order(null, "customer 1", 5));
        AssertHashCode(idAndName, new Point("a", 5));
        AssertHashCode(idAndName, new ClassWithoutEquals { Name = "a", Id = 5 });
        AssertHashCode((31 * 5) + 97, (5, "a"));
        AssertHashCode(0, new Nothing());
    }

    [Fact]
    public void TestNull()
    {
        Assert.Equal(0, ContentEqualityComparer<string>.Default.GetHashCode(null));
        Assert.Equal(0, ContentEqualityComparer<int?>.Default.GetHashCode(null));
        Assert.Equal(0, ContentEqualityComparer<object>.Default.GetHashCode(null));
        Assert.Equal(0, ContentEqualityComparer<Order>.Default.GetHashCode(null));

        AssertNotEqual<string?>(null, "");
        AssertNotEqual<int?>(null, 0);
        AssertNotEqual<object?>(null, "");
        AssertNotEqual<Order?>(null, new Order(null, "", 0));
        AssertNotEqual<ClassWithoutEquals?>(null, new ClassWithoutEquals());
        AssertNotEqual<Tuple1<int>?>(null, Tuple1.Of(0));
        AssertNotEqual<Row?>(null, new Row(0));
        AssertNotEqual<int[]?>(null, []);
        AssertNotEqual<Either<int, int>?>(null, Either.Left<int, int>(0));
        AssertNotEqual<IntValue?>(null, new IntValue());
        AssertNotEqual<Temperature?>(null, new Temperature());
        AssertNotEqual<Celsius?>(null, new Celsius(0));
        AssertNotEqual(new Order(null, "", 0), new Order("", "", 0));
        AssertEqual<Order?>(null, null);
        AssertEqual<int[]?>(null, null);
        AssertEqual<int?>(null, null);
        AssertEqual<Row?>(null, null);
        AssertEqual<Celsius?>(null, null);

        // classes without subclasses
        AssertNotEqual<RoundedCelsius?>(null, new RoundedCelsius(0));
        AssertNotEqual<Either<int, int>.Left?>(null, (Either<int, int>.Left)Either.Left<int, int>(0));
        AssertEqual<RoundedCelsius?>(null, null);
        AssertEqual<Temperature?>(null, null);
        AssertEqual<Either<int, int>.Left?>(null, null);
    }

    private enum Color
    {
        Red,
        Green,
        AlsoRed = Red,
    }

    private enum OrderedColor
    {
        Green,
        Red,
    }

    /// <summary>An enum constant is known by its name. Changing the order of the constants does not lose the
    /// state.</summary>
    [Fact]
    public void TestEnum()
    {
        AssertHashCode(JavaPrimitives.HashCode("Green"), Color.Green);
        AssertHashCode(JavaPrimitives.HashCode("Green"), OrderedColor.Green);
        AssertHashCode(7, (Color)7);
        AssertEqual(Color.Red, Color.AlsoRed);
        AssertNotEqual(Color.Red, Color.Green);
        AssertNotEqual<object>(Color.Green, OrderedColor.Green);
    }

    /// <summary>Records compare their arrays and lists by reference, and a class without <c>Equals</c>
    /// compares itself in the same way.</summary>
    [Fact]
    public void TestEqualityOfContent()
    {
        AssertEqual(
            new ClassWithoutEquals { Name = "a", Id = 5 }, new ClassWithoutEquals { Name = "a", Id = 5 });
        AssertNotEqual(
            new ClassWithoutEquals { Name = "a", Id = 5 }, new ClassWithoutEquals { Name = "a", Id = 6 });
        AssertNotEqual(
            new ClassWithoutEquals { Name = "a", Id = 5 }, new ClassWithoutEquals { Name = "b", Id = 5 });

        AssertEqual(new Basket([1, 2], ["a"]), new Basket([1, 2], ["a"]));
        AssertNotEqual(new Basket([1, 2], ["a"]), new Basket([1, 3], ["a"]));
        AssertNotEqual(new Basket([1, 2], ["a"]), new Basket([1, 2], ["b"]));
        AssertEqual(Tuple1.Of(new[] { 1, 2 }), Tuple1.Of(new[] { 1, 2 }));
        AssertEqual(Row.Of(new Basket([1, 2], ["a"])), Row.Of(new Basket([1, 2], ["a"])));
        AssertNotEqual(Row.Of(new Basket([1, 2], ["a"])), Row.Of(new Basket([1, 2], ["b"])));
        AssertEqual(
            Either.Left<Basket, int>(new Basket([1], ["a"])),
            Either.Left<Basket, int>(new Basket([1], ["a"])));
        AssertEqual((1, new[] { 1, 2 }), (1, new[] { 1, 2 }));

        AssertNotEqual(Either.Left<int, int>(1), Either.Right<int, int>(1));
        AssertNotEqual(Either.Right<int, int>(1), Either.Left<int, int>(1));
        AssertNotEqual(Tuple2.Of(1, 2), Tuple2.Of(2, 1));
        AssertNotEqual(0.0, -0.0);
        AssertEqual(double.NaN, BitConverter.Int64BitsToDouble(0x7ff8000000000001));
        AssertEqual(1.5m, 1.50m);
    }

    /// <summary>The comparison of this class ignores the case of the name, which the saved state does
    /// not.</summary>
    [Fact]
    public void TestOwnEqualsIsNotUsed()
    {
        Assert.Equal(new CaseInsensitive("a"), new CaseInsensitive("A"));
        AssertNotEqual(new CaseInsensitive("a"), new CaseInsensitive("A"));
        AssertEqual(new CaseInsensitive("a"), new CaseInsensitive("a"));
    }

    /// <summary>A field that is not serialized is lost in saved state, so it cannot belong to the
    /// key.</summary>
    [Fact]
    public void TestFieldThatIsNotSerialized()
    {
        AssertEqual(
            new WithCache { Id = 1, Cached = "a", Cache2 = 7 },
            new WithCache { Id = 1, Cached = "b", Cache2 = 8 });
        AssertNotEqual(new WithCache { Id = 1 }, new WithCache { Id = 2 });
        AssertHashCode(1, new WithCache { Id = 1, Cached = "a" });
    }

    [Fact]
    public void TestCollections()
    {
        // a serializer creates a collection of another class
        AssertEqual<IList<int>>(new[] { 1, 2 }, new List<int> { 1, 2 });
        AssertEqual<object>(ImmutableList.Create(1, 2), new[] { 1, 2 });
        AssertNotEqual<IList<int>>(new[] { 1, 2 }, new List<int> { 2, 1 });
        AssertNotEqual<IList<int>>(new[] { 1, 2 }, new List<int> { 1, 2, 3 });
        AssertEqual(new int[][] { [1], [2, 3] }, [[1], [2, 3]]);
        AssertNotEqual(new int[][] { [1], [2, 3] }, [[1, 2], [3]]);

        AssertEqual<object>(
            new Dictionary<string, int[]> { ["a"] = [1], ["b"] = [2] },
            new SortedDictionary<string, int[]>(StringComparer.Ordinal) { ["b"] = [2], ["a"] = [1] });
        AssertNotEqual(
            new Dictionary<string, int[]> { ["a"] = [1] }, new Dictionary<string, int[]> { ["a"] = [2] });
        AssertNotEqual(
            new Dictionary<string, int[]> { ["a"] = [1] }, new Dictionary<string, int[]> { ["b"] = [1] });
        AssertNotEqual(
            new Dictionary<string, int> { ["a"] = 1 }, new Dictionary<string, int> { ["a"] = 1, ["b"] = 2 });
        // the hash code of the array does not come from the dictionary
        AssertEqual(
            new Dictionary<Order, int> { [new Order("a", "b", 1)] = 1 },
            new Dictionary<Order, int> { [new Order("a", "b", 1)] = 1 });

        AssertEqual<object>(
            new HashSet<string> { "a", "b" }, new SortedSet<string>(StringComparer.Ordinal) { "b", "a" });
        AssertEqual<object>(ImmutableHashSet.Create(1, 2), new HashSet<int> { 2, 1 });
        AssertNotEqual(new HashSet<int> { 1, 2 }, [1, 3]);
        AssertNotEqual(new HashSet<int> { 1, 2 }, [1]);

        // other kinds of collections
        AssertNotEqual<object>(new HashSet<int> { 1, 2 }, new List<int> { 1, 2 });
        AssertNotEqual<object>(new List<int>(), new Dictionary<int, int>());
        AssertNotEqual<object>(new Dictionary<int, int>(), new HashSet<int>());
    }

    /// <summary>A dictionary or a set can compare its elements in another way, but only their content
    /// matters.</summary>
    [Fact]
    public void TestCollectionsWithOtherComparers()
    {
        // never equal in the dictionary
        Check(WithKeys(NewKey("a")), WithKeys(NewKey("a")), WithKeys(NewKey("b")));
        Check(WithKeys([1, 2]), WithKeys([1, 2]), WithKeys([2, 1]));
        Check(
            new HashSet<object> { NewKey("a") },
            new HashSet<object> { NewKey("a") },
            new HashSet<object> { NewKey("b") });

        // equal in the dictionary
        Check(
            WithKeys(new CaseInsensitive("a")),
            WithKeys(new CaseInsensitive("a")),
            WithKeys(new CaseInsensitive("A")));
        Check(
            new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase) { ["a"] = 0 },
            new Dictionary<string, int> { ["a"] = 0 },
            new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase) { ["A"] = 0 });

        // the same content more than once
        Check(
            WithKeys(NewKey("a"), NewKey("a"), NewKey("b")),
            new Dictionary<object, int> { [NewKey("b")] = 2, [NewKey("a")] = 1, [NewKey("a")] = 0 },
            WithKeys(NewKey("a"), NewKey("b"), NewKey("a")));
        Check(
            new HashSet<object?> { NewKey("a"), NewKey("a"), null },
            new HashSet<object?> { null, NewKey("a"), NewKey("a") },
            new HashSet<object?> { NewKey("a"), null });

        static ClassWithoutEquals NewKey(string name) => new() { Name = name };

        // the values are the positions of the keys
        static Dictionary<T, int> WithKeys<T>(params T[] keys)
            where T : notnull =>
            keys.Select(KeyValuePair.Create).ToDictionary();

        static void Check(object collection, object sameContent, object otherContent)
        {
            AssertEqual(collection, sameContent);
            AssertNotEqual(collection, otherContent);
            AssertEqual(Row.Of(collection), Row.Of(sameContent));
            AssertNotEqual(Row.Of(collection), Row.Of(otherContent));
        }
    }

    /// <summary>The value of a field that is declared as a list can be an array, but is restored as a
    /// list.</summary>
    [Fact]
    public void TestCollectionsInRows()
    {
        Check(new[] { 1, 2 }, new List<int> { 1, 2 });
        Check(new byte[] { 1, 200 }, new List<byte> { 1, 200 });
        Check(new sbyte[] { 1, -2 }, ImmutableList.Create<sbyte>(1, -2));
        Check(new[] { 0.5, -0.0 }, new List<double> { 0.5, -0.0 });
        Check(new[] { "a", null }, new List<string?> { "a", null });
        Check(new int[][] { [1], [2, 3] }, new List<IList<int>> { new List<int> { 1 }, new[] { 2, 3 } });
        Check(new SavingsAccount[] { new(1, "x", 0.5) }, new Account[] { new SavingsAccount(1, "x", 0.5) });
        Check(ImmutableSortedSet.Create("b", "a", "c"), new HashSet<string> { "b", "a", "c" });

        AssertNotEqual(Row.Of(new[] { 1, 2 }), Row.Of(new List<int> { 2, 1 }));
        AssertNotEqual(Row.Of(new[] { 1, 2 }), Row.Of(new HashSet<int> { 1, 2 }));
        AssertNotEqual(Row.Of(new List<int> { 1, 2 }), Row.Of(ImmutableSortedSet.Create(1, 2)));

        static void Check(object value, object restored)
        {
            AssertEqual(Row.Of(value), Row.Of(restored));
            AssertEqual(Row.Of("a", Row.Of(value)), Row.Of("a", Row.Of(restored)));
            AssertEqual(
                Row.Of(new Dictionary<string, object> { ["a"] = value }),
                Row.Of(new Dictionary<string, object> { ["a"] = restored }));
        }
    }

    /// <summary>After it has been restored, the row also has positions.</summary>
    [Fact]
    public void TestRowWithoutPositions()
    {
        Row row = Row.WithNames();
        row.SetField("name", "Ada");
        row.SetField("age", 36);
        Assert.Equal(
            "A row that was created with Row.WithNames() cannot be used in a key, since it would have "
                + "another hash code after it has been restored. Use Row.Of() or Row.WithPositions() "
                + "instead.",
            Assert.Throws<InvalidProgramException>(
                () => ContentEqualityComparer<Row>.Default.GetHashCode(row)).Message);
        Assert.Throws<InvalidProgramException>(
            () => ContentEqualityComparer<Tuple1<Row>>.Default.GetHashCode(Tuple1.Of(Row.Of(row))));

        Row restored = RowUtils.CreateRowWithNamedPositions(
            RowKind.Insert, ["Ada", 36], new() { ["name"] = 0, ["age"] = 1 });
        AssertEqual(restored, Row.Of("Ada", 36));
    }

    /// <summary>A serializer creates a collection of another class, whose elements can be compared in
    /// another way.</summary>
    [Fact]
    public void TestRestoredCollections()
    {
        StringComparer ignoreCase = StringComparer.OrdinalIgnoreCase;
        Check<IList<int>>(
            new[] { 2, 1 }, ImmutableSortedSet.Create(2, 1), new ArraySegment<int>([1, 2, 3], 1, 2));
        Check<IEnumerable<int>>(
            new[] { 2, 1 }, ImmutableSortedSet.Create(2, 1), new Queue<int>([2, 1]), Enumerable.Range(4, 2));
        Check<IReadOnlyCollection<Account>>(new SavingsAccount[] { new(1, "x", 0.5) });
        Check<ISet<string>>(
            new SortedSet<string>(ignoreCase) { "B", "a" }, ImmutableSortedSet.Create(ignoreCase, "B", "a"));
        Check<IDictionary<string, int[]>>(
            new SortedDictionary<string, int[]>(ignoreCase) { ["B"] = [1], ["a"] = [2, 3] },
            ImmutableDictionary.CreateRange(ignoreCase, [KeyValuePair.Create("B", new[] { 1 })]));
        Check<Dictionary<ClassWithoutEquals, IEnumerable<int>>>(
            new Dictionary<ClassWithoutEquals, IEnumerable<int>>
            {
                [new() { Id = 1 }] = Enumerable.Range(4, 2),
                [new() { Id = 1 }] = new[] { 2, 1 },
            });

        static void Check<T>(params T[] values)
            where T : notnull
        {
            TypeSerializer<T> serializer =
                TypeInformation.Of<T>().CreateSerializer(new SerializerConfigImpl());
            foreach (T value in values)
            {
                var output = new DataOutputSerializer(64);
                serializer.Serialize(value, output);
                T restored = serializer.Deserialize(new DataInputDeserializer(output.GetCopyOfBuffer()));
                Assert.True(ContentEqualityComparer<T>.Default.Equals(value, restored));
                Assert.Equal(
                    ContentEqualityComparer<T>.Default.GetHashCode(value),
                    ContentEqualityComparer<T>.Default.GetHashCode(restored));
            }
        }
    }

    /// <summary>These types are serialized as a list, so a set would be restored as one.</summary>
    [Fact]
    public void TestInterfacesOfListsAndSets()
    {
        AssertEqual(new Tags(["a", "b"]), new Tags(new List<string> { "a", "b" }));
        AssertNotEqual(new Tags(["a", "b"]), new Tags(["b", "a"]));
        AssertNotEqual(new Tags(["a", "b"]), new Tags(null));

        Assert.Equal(
            $"A set cannot be used in a key as '{typeof(IReadOnlyCollection<string>)}', since it would be a "
                + $"list after it has been restored. Declare it as '{typeof(IReadOnlySet<string>)}' instead.",
            Assert.Throws<InvalidProgramException>(
                () => ContentEqualityComparer<Tags>.Default.GetHashCode(
                    new Tags(new HashSet<string> { "a", "b" }))).Message);
        Assert.Throws<InvalidProgramException>(
            () => ContentEqualityComparer<IEnumerable<int>>.Default.GetHashCode(new SortedSet<int>()));
        Assert.Throws<InvalidProgramException>(
            () => ContentEqualityComparer<ICollection<int>>.Default.GetHashCode(new HashSet<int>()));
        Assert.Throws<InvalidProgramException>(
            () => ContentEqualityComparer<List<IEnumerable<int>>>.Default.GetHashCode([new HashSet<int>()]));
    }

    /// <summary>A value has the same hash code no matter as which type it is declared.</summary>
    [Fact]
    public void TestSubclasses()
    {
        var savings = new SavingsAccount(1, "x", 0.5);
        int hash = ContentEqualityComparer<SavingsAccount>.Default.GetHashCode(savings);
        Assert.Equal(hash, ContentEqualityComparer<Account>.Default.GetHashCode(savings));
        Assert.Equal(hash, ContentEqualityComparer<IAccount>.Default.GetHashCode(savings));
        Assert.Equal(hash, ContentEqualityComparer<object>.Default.GetHashCode(savings));
        AssertHashCode(hash, new Tuple1<Account>(savings));

        AssertEqual<Account>(savings, new SavingsAccount(1, "x", 0.5));
        AssertNotEqual<Account>(savings, new SavingsAccount(1, "x", 0.25));
        AssertNotEqual<Account>(savings, new SavingsAccount(2, "x", 0.5));
        AssertNotEqual(savings, new Account(1, "x"));
        AssertNotEqual(new Account(1, "x"), savings);
        AssertNotEqual<IAccount>(new Account(1, "x"), savings);
        AssertEqual<IAccount>(new Account(1, "x"), new Account(1, "x"));
        AssertNotEqual<object>(1, 1L);
        AssertNotEqual<object>("1", 1);
    }

    /// <summary>A class can refer to itself.</summary>
    [Fact]
    public void TestRecursiveType()
    {
        var node = new Node(1, new Node(2, null));
        AssertEqual(node, new Node(1, new Node(2, null)));
        AssertNotEqual(node, new Node(1, new Node(3, null)));
        AssertNotEqual(node, new Node(1, null));
        AssertHashCode((31 * ((31 * 0) + 2)) + 1, new Node(1, new Node(2, null)));
    }

    /// <summary>For a class with its own serializer, the content is what it writes.</summary>
    [Fact]
    public void TestTypesWithOwnSerialization()
    {
        AssertHashCode(
            (31 * ((31 * ((31 * ((31 * 1) + 0)) + 0)) + 0)) - 1, new Temperature { Degrees = 255 });
        AssertEqual(
            new Temperature { Degrees = 20, Comment = "warm" },
            new Temperature { Degrees = 20, Comment = "cold" });
        AssertNotEqual(new Temperature { Degrees = 20 }, new Temperature { Degrees = 21 });

        // by the type information factory
        AssertHashCode((31 * ((31 * ((31 * ((31 * 1) + 0)) + 0)) + 0)) - 1, new Celsius(255));
        AssertEqual(new Celsius(20), new Celsius(20));
        AssertNotEqual(new Celsius(20), new Celsius(21));

        // the serializer of the base class also writes its subclasses
        AssertEqual<Celsius>(new Celsius(20), new RoundedCelsius(20.4));
        AssertNotEqual<Celsius>(new Celsius(20), new RoundedCelsius(20.6));
        AssertEqual(new RoundedCelsius(20.6), new RoundedCelsius(21.4));
        AssertNotEqual<object>(new RoundedCelsius(20.6), 21);

        // by a factory that is registered for a collection
        TypeExtractor.RegisterFactory(typeof(IList<Reading>), typeof(ReadingsFactory));
        ContentEqualityComparer<IList<Reading>> comparer = ContentEqualityComparer<IList<Reading>>.Default;
        Reading[] readings = [new(1, "warm")];
        List<Reading> sameId = [new(1, "cold")];
        Assert.True(comparer.Equals(readings, sameId));
        Assert.Equal(comparer.GetHashCode(readings), comparer.GetHashCode(sameId));
        Assert.False(comparer.Equals(readings, [new(2, "warm")]));
        AssertNotEqual<IEnumerable<Reading>>(readings, sameId);
    }

    [Fact]
    public void TestTypesWithoutKnownContent()
    {
        InvalidTypesException e = Assert.Throws<InvalidTypesException>(
            () => ContentEqualityComparer<WithHiddenField>.Default);
        Assert.Contains("the field '<secret>P' is neither public nor that of a property", e.Message);
        // the message is the same each time
        Assert.Equal(
            e.Message,
            Assert.Throws<InvalidTypesException>(
                () => ContentEqualityComparer<WithHiddenField>.Default).Message);

        Assert.Throws<InvalidTypesException>(
            () => ContentEqualityComparer<Uri>.Default.GetHashCode(new Uri("http://localhost")));
        Assert.Throws<InvalidTypesException>(
            () => ContentEqualityComparer<object>.Default.GetHashCode(new WithHiddenField(1)));
        Assert.Throws<InvalidTypesException>(
            () => ContentEqualityComparer<Tuple1<WithHiddenField>>.Default.GetHashCode(
                new Tuple1<WithHiddenField>(new WithHiddenField(1))));
    }

    [Fact]
    public async Task TestConcurrentUse()
    {
        int[] hashes = await Task.WhenAll(Enumerable.Range(0, 8).Select(i => Task.Run(
            () => ContentEqualityComparer<Tuple3<Celsius, Temperature, FirstUse>>.Default.GetHashCode(
                Tuple3.Of(new Celsius(20), new Temperature { Degrees = 20 }, new FirstUse(1))))));
        Assert.Single(hashes.Distinct());
    }

    // --------------------------------------------------------------------------------------------

    private static void AssertHashCode<T>(int expected, T value)
    {
        Assert.Equal(expected, ContentEqualityComparer<T>.Default.GetHashCode(value));
        Assert.Equal(expected, ContentEqualityComparer<object>.Default.GetHashCode(value));
        AssertEqual(value, value);
    }

    private static void AssertEqual<T>(T first, T second)
    {
        Assert.True(ContentEqualityComparer<T>.Default.Equals(first, second));
        Assert.True(ContentEqualityComparer<object>.Default.Equals(first, second));
        Assert.Equal(
            ContentEqualityComparer<T>.Default.GetHashCode(first),
            ContentEqualityComparer<T>.Default.GetHashCode(second));
    }

    private static void AssertNotEqual<T>(T first, T second)
    {
        Assert.False(ContentEqualityComparer<T>.Default.Equals(first, second));
        Assert.False(ContentEqualityComparer<T>.Default.Equals(second, first));
        Assert.False(ContentEqualityComparer<object>.Default.Equals(first, second));
        Assert.False(ContentEqualityComparer<object>.Default.Equals(second, first));
    }

    private sealed record Order(string? Name, string Customer, int Id);

    private readonly record struct Point(string Name, int Id);

    private sealed record Nothing;

    private sealed record Basket(int[] Amounts, List<string> Articles);

    private sealed record Tags(IReadOnlyCollection<string>? Names);

    private sealed record Node(int Value, Node? Next);

    private sealed record FirstUse(int Id);

    public sealed class ClassWithoutEquals
    {
        public int Id;

        public string? Name { get; set; }
    }

    private interface IAccount
    {
    }

    public record Account(int Id, string Owner) : IAccount;

    public sealed record SavingsAccount(int Id, string Owner, double Rate) : Account(Id, Owner);

    private sealed class CaseInsensitive(string name)
    {
        public string Name { get; } = name;

        public override bool Equals(object? obj) =>
            obj is CaseInsensitive other && Name.Equals(other.Name, StringComparison.OrdinalIgnoreCase);

        public override int GetHashCode() => StringComparer.OrdinalIgnoreCase.GetHashCode(Name);
    }

    private sealed class WithCache
    {
        [NonSerialized]
        private int _cache;

        public int Id { get; set; }

        [field: NonSerialized]
        public string? Cached { get; set; }

        public int Cache2
        {
            get => _cache;
            set => _cache = value;
        }
    }

    private sealed class WithHiddenField(int secret)
    {
        public int Doubled() => 2 * secret;
    }

    private sealed class Temperature : IValue
    {
        public int Degrees { get; set; }

        public string? Comment { get; set; }

        public void Write(IDataOutputView output) => output.WriteInt(Degrees);

        public void Read(IDataInputView input) => Degrees = input.ReadInt();
    }

    public record Reading(int Id, string Comment);

    /// <summary>Its serializer leaves out the comments.</summary>
    private sealed class ReadingsFactory : TypeInfoFactory<IList<Reading>>
    {
        public override TypeInformation<IList<Reading>> CreateTypeInfo(
            Type t, IReadOnlyDictionary<string, TypeInformation?> genericParameters) =>
            Types.List(Types.Pojo<Reading>(new Dictionary<string, TypeInformation> { ["Id"] = Types.Int }));
    }

    [TypeInfo(typeof(CelsiusFactory))]
    private class Celsius(int degrees)
    {
        public int GetDegrees() => degrees;
    }

    private sealed class RoundedCelsius(double degrees) : Celsius((int)Math.Round(degrees));

    private sealed class CelsiusFactory : TypeInfoFactory<Celsius>
    {
        public override TypeInformation<Celsius> CreateTypeInfo(
            Type t, IReadOnlyDictionary<string, TypeInformation?> genericParameters) => new CelsiusTypeInfo();
    }

    private sealed class CelsiusTypeInfo : TypeInformation<Celsius>
    {
        public override bool IsBasicType => false;

        public override bool IsTupleType => false;

        public override int Arity => 1;

        public override int TotalFields => 1;

        public override Type TypeClass => typeof(Celsius);

        public override bool IsKeyType => false;

        public override TypeSerializer<Celsius> CreateSerializer(ISerializerConfig config) =>
            new CelsiusSerializer();

        public override string ToString() => "Celsius";

        public override bool Equals(object? obj) => obj is CelsiusTypeInfo;

        public override int GetHashCode() => 0;

        public override bool CanEqual(object obj) => obj is CelsiusTypeInfo;
    }

    private sealed class CelsiusSerializer : TypeSerializerSingleton<Celsius>
    {
        public override bool IsImmutableType => true;

        public override Celsius CreateInstance() => new(0);

        public override Celsius Copy(Celsius from) => from;

        public override Celsius Copy(Celsius from, Celsius reuse) => from;

        public override int Length => 4;

        public override void Serialize(Celsius record, IDataOutputView target) =>
            target.WriteInt(record.GetDegrees());

        public override Celsius Deserialize(IDataInputView source) => new(source.ReadInt());

        public override Celsius Deserialize(Celsius reuse, IDataInputView source) => Deserialize(source);

        public override void Copy(IDataInputView source, IDataOutputView target) =>
            target.WriteInt(source.ReadInt());

        public override TypeSerializerSnapshot<Celsius> SnapshotConfiguration() =>
            throw new NotSupportedException();
    }
}
