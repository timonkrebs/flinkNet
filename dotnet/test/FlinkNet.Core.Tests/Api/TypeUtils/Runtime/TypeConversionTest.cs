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
using System.Collections.ObjectModel;
using FlinkNet.Api.TypeUtils.Runtime;
using Xunit;

namespace FlinkNet.Tests.Api.TypeUtils.Runtime;

/// <summary>Tests for <see cref="TypeConversion"/>.</summary>
public class TypeConversionTest
{
    [Fact]
    public void TestSerializedType()
    {
        AssertSerializedType<int?, int>();
        AssertSerializedType<DayOfWeek?, DayOfWeek>();

        AssertSerializedType<List<string>, IList<string>>();
        AssertSerializedType<IReadOnlyList<string>, IList<string>>();
        AssertSerializedType<ICollection<string>, IList<string>>();
        AssertSerializedType<IReadOnlyCollection<string>, IList<string>>();
        AssertSerializedType<IEnumerable<string>, IList<string>>();
        AssertSerializedType<Dictionary<string, int>, IDictionary<string, int>>();
        AssertSerializedType<IReadOnlyDictionary<string, int>, IDictionary<string, int>>();
        AssertSerializedType<HashSet<string>, ISet<string>>();
        AssertSerializedType<IReadOnlySet<string>, ISet<string>>();

        // the type arguments stay the same
        AssertSerializedType<List<List<int?>>, IList<List<int?>>>();

        static void AssertSerializedType<T, TSerialized>()
        {
            Assert.Equal(typeof(TSerialized), TypeConversion.GetSerializedType(typeof(T)));
            Assert.Equal(typeof(TSerialized), TypeConversion.GetSerializedType(typeof(TSerialized)));
            Assert.True(TypeConversion.IsAssignable(typeof(T), typeof(TSerialized)));
            Assert.True(TypeConversion.IsAssignable(typeof(T), typeof(T)));
        }
    }

    [Fact]
    public void TestOtherTypes()
    {
        Type[] types =
        [
            typeof(int), typeof(string), typeof(object), typeof(int[]), typeof(LinkedList<int>),
            typeof(SortedSet<int>), typeof(ReadOnlyCollection<int>), typeof(Tuple<int>), typeof(List<>),
        ];
        Assert.All(types[..^1], type => Assert.Equal(type, TypeConversion.GetSerializedType(type)));

        Assert.True(TypeConversion.IsAssignable(typeof(object), typeof(string)));
        Assert.True(TypeConversion.IsAssignable(typeof(IEnumerable<int>), typeof(int[])));
        Assert.False(TypeConversion.IsAssignable(typeof(string), typeof(object)));
        Assert.False(TypeConversion.IsAssignable(typeof(int), typeof(int?)));
        Assert.False(TypeConversion.IsAssignable(typeof(int), typeof(long)));
        Assert.False(TypeConversion.IsAssignable(typeof(List<int>), typeof(ISet<int>)));
        Assert.False(TypeConversion.IsAssignable(typeof(List<int>), typeof(IList<long>)));
        Assert.False(TypeConversion.IsAssignable(typeof(IList<int>), typeof(int)));
    }

    [Fact]
    public void TestNullableValueTypes()
    {
        Assert.Equal(5, TypeConversion.Compile<int?, int>()(5));
        Assert.Equal(5, TypeConversion.Compile<int, int?>()(5));
        Assert.Throws<InvalidOperationException>(() => TypeConversion.Compile<int?, int>()(null));
    }

    /// <summary>Most collections implement the other type, so they do not have to be copied.</summary>
    [Fact]
    public void TestSameObject()
    {
        AssertSame<List<int>, IList<int>>([1]);
        AssertSame<IReadOnlyList<int>, IList<int>>([1]);
        AssertSame<IReadOnlyList<int>, IList<int>>(new List<int> { 1 });
        AssertSame<IReadOnlyList<int>, IList<int>>(new ReadOnlyCollection<int>([1]));
        AssertSame<ICollection<int>, IList<int>>(new List<int> { 1 });
        AssertSame<IReadOnlyCollection<int>, IList<int>>(new[] { 1 });
        AssertSame<IEnumerable<int>, IList<int>>(ImmutableList.Create(1));
        AssertSame<Dictionary<int, int>, IDictionary<int, int>>(new() { [1] = 1 });
        AssertSame<IReadOnlyDictionary<int, int>, IDictionary<int, int>>(
            new Dictionary<int, int> { [1] = 1 });
        AssertSame<HashSet<int>, ISet<int>>([1]);
        AssertSame<IReadOnlySet<int>, ISet<int>>(new SortedSet<int> { 1 });

        // the way back
        AssertSame<IList<int>, List<int>>(new List<int> { 1 });
        AssertSame<IList<int>, IReadOnlyList<int>>(new List<int> { 1 });
        AssertSame<IList<int>, IEnumerable<int>>(new List<int> { 1 });
        AssertSame<IDictionary<int, int>, Dictionary<int, int>>(new Dictionary<int, int> { [1] = 1 });
        AssertSame<ISet<int>, HashSet<int>>(new HashSet<int> { 1 });

        static void AssertSame<TFrom, TTo>(TFrom value)
            where TFrom : class
            where TTo : class =>
            Assert.Same(value, TypeConversion.Compile<TFrom, TTo>()(value));
    }

    /// <summary>Other collections are copied into one that both types stand for.</summary>
    [Fact]
    public void TestCopy()
    {
        int[] elements = [3, 1, 2];
        List<int> list = [3, 1, 2];

        AssertCopy<IEnumerable<int>, IList<int>>(elements.Where(i => i > 0), list);
        AssertCopy<ICollection<int>, IList<int>>(new HashSet<int>(elements), list);
        AssertCopy<IReadOnlyCollection<int>, IList<int>>(new Queue<int>(elements), list);
        AssertCopy<IList<int>, List<int>>(elements, list);
        AssertCopy<IList<int>, IReadOnlyList<int>>(new OnlyList(elements), list);
        AssertCopy<ISet<int>, HashSet<int>>(new SortedSet<int>(elements), new HashSet<int> { 1, 2, 3 });
        AssertCopy<IDictionary<int, int>, Dictionary<int, int>>(
            new SortedList<int, int> { [2] = 5, [1] = 6 }, new Dictionary<int, int> { [1] = 6, [2] = 5 });
        AssertCopy<IReadOnlyDictionary<int, int>, IDictionary<int, int>>(
            new OnlyReadOnlyDictionary(new Dictionary<int, int> { [2] = 5 }),
            new Dictionary<int, int> { [2] = 5 });

        static void AssertCopy<TFrom, TTo>(TFrom value, object expected)
        {
            object? copy = TypeConversion.Compile<TFrom, TTo>()(value);
            Assert.IsType(expected.GetType(), copy);
            Assert.Equal(expected, copy);
        }
    }

    /// <summary>The copies compare elements and keys as in Java, as the deserialized collections
    /// do.</summary>
    [Fact]
    public void TestComparerOfCopies()
    {
        ISet<double> set = new SortedSet<double> { 0.0 };
        HashSet<double> setCopy = TypeConversion.Compile<ISet<double>, HashSet<double>>()(set);
        Assert.True(setCopy.Add(-0.0));

        IDictionary<double, int> dictionary = new SortedList<double, int> { [0.0] = 1 };
        Dictionary<double, int> dictionaryCopy =
            TypeConversion.Compile<IDictionary<double, int>, Dictionary<double, int>>()(dictionary);
        Assert.True(dictionaryCopy.TryAdd(-0.0, 2));
    }

    [Fact]
    public void TestNull()
    {
        AssertNull<List<int>, IList<int>>();
        AssertNull<IList<int>, List<int>>();
        AssertNull<IEnumerable<int>, IList<int>>();
        AssertNull<IReadOnlyDictionary<int, int>, IDictionary<int, int>>();
        AssertNull<IDictionary<int, int>, Dictionary<int, int>>();
        AssertNull<ISet<int>, HashSet<int>>();

        static void AssertNull<TFrom, TTo>()
            where TFrom : class
            where TTo : class =>
            Assert.Null(TypeConversion.Compile<TFrom?, TTo>()(null));
    }

    /// <summary>A list that does not implement the interface for read-only lists.</summary>
    private sealed class OnlyList(IList<int> list) : IList<int>
    {
        public int Count => list.Count;

        public bool IsReadOnly => true;

        public int this[int index]
        {
            get => list[index];
            set => throw new NotSupportedException();
        }

        public IEnumerator<int> GetEnumerator() => list.GetEnumerator();

        System.Collections.IEnumerator System.Collections.IEnumerable.GetEnumerator() => GetEnumerator();

        public bool Contains(int item) => list.Contains(item);

        public int IndexOf(int item) => list.IndexOf(item);

        public void CopyTo(int[] array, int arrayIndex) => list.CopyTo(array, arrayIndex);

        public void Add(int item) => throw new NotSupportedException();

        public void Clear() => throw new NotSupportedException();

        public void Insert(int index, int item) => throw new NotSupportedException();

        public bool Remove(int item) => throw new NotSupportedException();

        public void RemoveAt(int index) => throw new NotSupportedException();
    }

    /// <summary>A dictionary that does not implement the interface for other dictionaries.</summary>
    private sealed class OnlyReadOnlyDictionary(IReadOnlyDictionary<int, int> dictionary)
        : IReadOnlyDictionary<int, int>
    {
        public int Count => dictionary.Count;

        public IEnumerable<int> Keys => dictionary.Keys;

        public IEnumerable<int> Values => dictionary.Values;

        public int this[int key] => dictionary[key];

        public bool ContainsKey(int key) => dictionary.ContainsKey(key);

        public bool TryGetValue(int key, out int value) => dictionary.TryGetValue(key, out value);

        public IEnumerator<KeyValuePair<int, int>> GetEnumerator() => dictionary.GetEnumerator();

        System.Collections.IEnumerator System.Collections.IEnumerable.GetEnumerator() => GetEnumerator();
    }
}
