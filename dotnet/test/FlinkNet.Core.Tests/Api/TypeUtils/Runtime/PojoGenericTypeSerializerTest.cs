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
using FlinkNet.Tests.Api.Common.TypeUtils;
using FlinkNet.Util;
using static FlinkNet.Tests.Api.TypeUtils.Runtime.GenericTestObjects;

namespace FlinkNet.Tests.Api.TypeUtils.Runtime;

/// <summary>
/// Tests the serializers of classes with collections and of other classes.
///
/// <para>PORT NOTE: the counterpart of Java's <c>AbstractGenericTypeSerializerTest</c>. There, the fields
/// are private, so the classes are not POJOs, and Kryo serializes them.</para>
/// </summary>
public abstract class PojoGenericTypeSerializerTestBase<T>(params T[] instances) : SerializerTestBase<T>
    where T : class
{
    protected override TypeSerializer<T> CreateSerializer() =>
        TypeInformation.Of<T>().CreateSerializer(new SerializerConfigImpl());

    protected override int ExpectedLength => -1;

    protected override T[] GetTestData() => instances;
}

/// <inheritdoc/>
public class PojoSimpleTypesTest()
    : PojoGenericTypeSerializerTestBase<SimpleTypes>([new(), .. CreateSimpleTypes(6)]);

/// <inheritdoc/>
public class PojoCompositeObjectTest() : PojoGenericTypeSerializerTestBase<ComplexNestedObject1>(
    new(5626435), new(76923), new(-1100), new(0), new(44));

/// <inheritdoc/>
public class PojoNestedObjectsTest()
    : PojoGenericTypeSerializerTestBase<ComplexNestedObject2>([new(), .. CreateNestedObjects(3)]);

/// <inheritdoc/>
public class PojoBeanStyleObjectsTest() : PojoGenericTypeSerializerTestBase<Book>(
    new(976243875L, "The Serialization Odyssey", 42),
    new(0L, "Debugging byte streams", 1337),
    new(-1L, "Low level interfaces", 0xC0FFEE));

/// <inheritdoc/>
public class PojoWithCollectionTest() : PojoGenericTypeSerializerTestBase<BookAuthor>(
    new(976243875L, ["A", "B", "C", "D", "E"], "Arno Nym"), new(987654321L, [], "The Saurus"));

/// <inheritdoc/>
public class PojoNestedInterfacesTest() : PojoGenericTypeSerializerTestBase<SimpleWithNestedInterfaces>(
    new("Hello", 1), new("Ciao", 2), new("Foo", 3));

/// <summary>The objects that the serializers are tested with.</summary>
public static class GenericTestObjects
{
    private const int Seed = 349712539;

    public static IEnumerable<SimpleTypes> CreateSimpleTypes(int count)
    {
        var rnd = new Random(Seed);
        return Enumerable.Range(0, count).Select(_ => new SimpleTypes(
            rnd.Next(int.MinValue, int.MaxValue),
            rnd.NextInt64(long.MinValue, long.MaxValue),
            (sbyte)rnd.Next(sbyte.MinValue, sbyte.MaxValue),
            StringUtils.GetRandomString(rnd, 10, 100),
            (short)rnd.Next(short.MinValue, short.MaxValue),
            rnd.NextDouble()));
    }

    public static IEnumerable<ComplexNestedObject2> CreateNestedObjects(int count)
    {
        var rnd = new Random(Seed);
        return Enumerable.Range(0, count).Select(_ => new ComplexNestedObject2(rnd));
    }

    public sealed class SimpleWithNestedInterfaces
    {
        public IDictionary<string, int> Map1;
        public IList<string> List;

        public SimpleWithNestedInterfaces()
        {
            Map1 = new Dictionary<string, int>();
            List = [];
        }

        public SimpleWithNestedInterfaces(string str, int i)
        {
            Map1 = new Dictionary<string, int> { [str] = i };
            List = [str];
        }

        public override bool Equals(object? obj) =>
            obj is SimpleWithNestedInterfaces that
                && List.SequenceEqual(that.List)
                && Map1.Count == that.Map1.Count
                && Map1.All(that.Map1.Contains);

        public override int GetHashCode() => List.Count;
    }

    public sealed class SimpleTypes(int iVal, long lVal, sbyte bVal, string sVal, short rVal, double dVal)
    {
        public readonly int IVal = iVal;
        public readonly long LVal = lVal;
        public readonly sbyte BVal = bVal;
        public readonly string SVal = sVal;
        public readonly short RVal = rVal;
        public readonly double DVal = dVal;

        public SimpleTypes()
            : this(0, 0, 0, "", 0, 0)
        {
        }

        public override bool Equals(object? obj) =>
            obj is SimpleTypes other && ToString() == other.ToString();

        public override int GetHashCode() => IVal;

        public override string ToString() => (IVal, LVal, BVal, SVal, RVal, DVal).ToString();
    }

    public class ComplexNestedObject1
    {
        public double DoubleValue;

        public List<string>? StringList;

        public ComplexNestedObject1()
        {
        }

        public ComplexNestedObject1(int offInit)
        {
            DoubleValue = 6293485.6723 + offInit;
            string[] words = ["A", "somewhat", "random", "collection", "of", "strings"];
            StringList = words.Select(word => word + offInit).ToList();
        }

        public override bool Equals(object? obj) =>
            obj is ComplexNestedObject1 other
                && other.DoubleValue == DoubleValue
                && StringList!.SequenceEqual(other.StringList!);

        public override int GetHashCode() => DoubleValue.GetHashCode();
    }

    public class ComplexNestedObject2
    {
        public long LongValue;

        public readonly Dictionary<string, ComplexNestedObject1> TheMap = [];

        public ComplexNestedObject2()
        {
        }

        public ComplexNestedObject2(Random rnd)
        {
            LongValue = rnd.NextInt64();
            for (int i = 0; i < 6; i++)
            {
                TheMap.Add(rnd.NextInt64().ToString(), new(rnd.Next()));
            }
        }

        public override bool Equals(object? obj) =>
            obj is ComplexNestedObject2 other
                && other.LongValue == LongValue
                && TheMap.Count == other.TheMap.Count
                && TheMap.All(other.TheMap.Contains);

        public override int GetHashCode() => LongValue.GetHashCode();
    }

    public class Book
    {
        public long BookId { get; set; }

        public string? Title { get; set; }

        public long AuthorId { get; set; }

        public Book()
        {
        }

        public Book(long bookId, string title, long authorId)
        {
            BookId = bookId;
            Title = title;
            AuthorId = authorId;
        }

        public override bool Equals(object? obj) =>
            obj is Book other
                && (BookId, Title, AuthorId) == (other.BookId, other.Title, other.AuthorId);

        public override int GetHashCode() => BookId.GetHashCode();
    }

    public class BookAuthor
    {
        public long AuthorId { get; set; }

        public List<string>? BookTitles { get; set; }

        public string? AuthorName { get; set; }

        public BookAuthor()
        {
        }

        public BookAuthor(long authorId, List<string> bookTitles, string authorName)
        {
            AuthorId = authorId;
            BookTitles = bookTitles;
            AuthorName = authorName;
        }

        public override bool Equals(object? obj) =>
            obj is BookAuthor other
                && (AuthorId, AuthorName) == (other.AuthorId, other.AuthorName)
                && BookTitles!.SequenceEqual(other.BookTitles!);

        public override int GetHashCode() => AuthorId.GetHashCode();
    }
}
