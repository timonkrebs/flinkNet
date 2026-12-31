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

using System.Collections;
using System.Collections.Concurrent;
using System.Collections.Frozen;
using System.Collections.Immutable;
using System.Globalization;
using System.Linq.Expressions;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.RegularExpressions;
using FlinkNet.Api.Common.Functions;
using FlinkNet.Api.Common.State;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Api.Tuples;
using FlinkNet.Core.Memory;
using FlinkNet.Util;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;
using InvalidProgramException = FlinkNet.Api.Common.InvalidProgramException;

namespace FlinkNet.Tests.Util;

/// <summary>
/// Tests for <see cref="InstantiationUtil.Clone{T}"/>, which copies the function of an operator for each of
/// its parallel instances. The tests with the names of Java's <c>ClosureCleanerTest</c> come first.
/// </summary>
public class ObjectCopierTest
{
    // ------------------------------------------------------------------------
    //  Java's ClosureCleanerTest
    // ------------------------------------------------------------------------

    /// <summary>In Java, the function refers to its creator without using it.</summary>
    [Fact]
    public void TestCleanedNonSerializable()
    {
        IMapFunction<int, int> map = new NonCopyableMapCreator(1).GetMap();
        Assert.Equal(4, InstantiationUtil.Clone(map).Map(3));
    }

    [Fact]
    public void TestSerializable()
    {
        IMapFunction<int, int> map = new CopyableMapCreator(1).GetMap();
        Assert.Equal(4, InstantiationUtil.Clone(map).Map(3));
    }

    [Fact]
    public void TestNestedSerializable()
    {
        IMapFunction<int, int> map = new NestedCopyableMapCreator(1).GetMap();
        Assert.Equal(4, InstantiationUtil.Clone(map).Map(3));
    }

    [Fact]
    public void TestNestedNonSerializable()
    {
        IMapFunction<int, int> map = new NestedNonCopyableMapCreator(1).GetMap();
        Assert.Throws<InvalidProgramException>(() => InstantiationUtil.Clone(map));
    }

    [Fact]
    public void TestWrapperClass()
    {
        IMapFunction<int, int> wrapped = new WrapperMapFunction(new NonCopyableMapCreator(1).GetMap());
        Assert.Equal(4, InstantiationUtil.Clone(wrapped).Map(3));
    }

    [Fact]
    public void TestComplexTopLevelClassClean()
    {
        IMapFunction<int, int> complexMap = new ComplexMap(new LambdaMap(value => value + 1));
        Assert.Equal(5, InstantiationUtil.Clone(complexMap).Map(3));
    }

    [Fact]
    public void TestSelfReferencingClean()
    {
        var selfReferencing = new NestedSelfReferencing();

        NestedSelfReferencing copy = InstantiationUtil.Clone(selfReferencing);

        Assert.NotSame(selfReferencing, copy);
        Assert.Same(copy, copy.Cycle());
    }

    [Fact]
    public void TestRealOuterStaticClassInnerStaticClassInnerAnonymousOrLocalClass()
    {
        IMapFunction<int, int> wrapped = new WrapperMapFunction(new NonCopyableMapCreator(1).GetMap());
        var tuple = new Tuple1<IMapFunction<int, int>>(wrapped);
        Assert.Equal(4, InstantiationUtil.Clone(tuple).F0!.Map(3));
    }

    [Fact]
    public void TestRecursiveClass()
    {
        var inner = new RecursiveClass(null);
        RecursiveClass copy = InstantiationUtil.Clone(new RecursiveClass(inner));

        Assert.NotNull(copy.Recurse);
        Assert.NotSame(inner, copy.Recurse);
        Assert.Null(copy.Recurse.Recurse);
    }

    // ------------------------------------------------------------------------
    //  Objects and their fields (not in Java)
    // ------------------------------------------------------------------------

    [Fact]
    public void TestNullAndValues()
    {
        Assert.Null(InstantiationUtil.Clone<object?>(null));
        Assert.Equal(5, InstantiationUtil.Clone(5));
        Assert.Equal(new DateTime(2024, 1, 2), InstantiationUtil.Clone(new DateTime(2024, 1, 2)));

        int?[] nullable = InstantiationUtil.Clone(new int?[] { 1, null });
        Assert.Equal([1, null], nullable);

        List<int> list = [1];
        (List<int> List, int Number) pair = InstantiationUtil.Clone((list, 7));
        Assert.Equal(7, pair.Number);
        Assert.Equal(list, pair.List);
        Assert.NotSame(list, pair.List);
    }

    [Fact]
    public void TestStateIsNotShared()
    {
        var original = new CountingFunction("a") { Tags = { "x" }, Position = new Position(1, [2]) };
        original.Map(1);

        CountingFunction copy = InstantiationUtil.Clone(original);
        copy.Map(2);
        copy.Tags.Add("y");
        copy.Position.Values[0] = 9;

        Assert.Equal(1, original.Count);
        Assert.Equal([1], original.Seen);
        Assert.Equal(["x"], original.Tags);
        Assert.Equal(new[] { 2 }, original.Position.Values);
        Assert.Equal(2, copy.Count);
        Assert.Equal([1, 2], copy.Seen);
        Assert.Equal("a", copy.Name);
        Assert.Equal(1, copy.Position.Row);
    }

    [Fact]
    public void TestNonSerializedFields()
    {
        var original = new WithTransientFields
        {
            Kept = "kept",
            Number = 5,
            Text = "text",
            Struct = new TransientStruct { Kept = [1], Dropped = [2] },
            Cached = new CachedNumber { Number = 6, Square = 36 },
        };
        original.SetHidden("hidden");

        WithTransientFields copy = InstantiationUtil.Clone(original);

        Assert.Equal("kept", copy.Kept);
        Assert.Equal(0, copy.Number);
        Assert.Null(copy.Text);
        Assert.Null(copy.GetHidden());
        Assert.Equal(new[] { 1 }, copy.Struct.Kept);
        Assert.Null(copy.Struct.Dropped);
        Assert.Equal(6, copy.Cached.Number);
        Assert.Equal(0, copy.Cached.Square);
        Assert.Equal(5, original.Number);
        Assert.Equal(new[] { 2 }, original.Struct.Dropped);
    }

    [Fact]
    public void TestRuntimeContextIsNotCopied()
    {
        var function = new RichFunction();
        function.RuntimeContext = null!;
        Assert.Throws<InvalidOperationException>(() => InstantiationUtil.Clone(function).RuntimeContext);
    }

    [Fact]
    public void TestSameObjectIsCopiedOnce()
    {
        var shared = new List<int> { 1 };
        var original = new object[] { shared, shared, new object[1] };
        ((object[])original[2])[0] = original;

        object[] copy = InstantiationUtil.Clone(original);

        Assert.NotSame(shared, copy[0]);
        Assert.Same(copy[0], copy[1]);
        Assert.Same(copy, ((object[])copy[2])[0]);
    }

    [Fact]
    public void TestLongChain()
    {
        var first = new RecursiveClass(null);
        for (int i = 0; i < 200_000; i++)
        {
            first = new RecursiveClass(first);
        }

        int length = 0;
        for (RecursiveClass? node = InstantiationUtil.Clone(first); node is not null; node = node.Recurse)
        {
            length++;
        }

        Assert.Equal(200_001, length);
    }

    [Fact]
    public void TestArrays()
    {
        var item = new StringBuilder("a");
        var grid = new StringBuilder?[2, 3];
        grid[1, 2] = item;
        StringBuilder?[,] gridCopy = InstantiationUtil.Clone(grid);
        Assert.Equal("a", gridCopy[1, 2]!.ToString());
        Assert.NotSame(item, gridCopy[1, 2]);
        Assert.Null(gridCopy[0, 0]);

        var positions = new Position[2, 2];
        positions[1, 0] = new Position(1, [5]);
        Position[,] positionsCopy = InstantiationUtil.Clone(positions);
        Assert.Equal(new[] { 5 }, positionsCopy[1, 0].Values);
        Assert.NotSame(positions[1, 0].Values, positionsCopy[1, 0].Values);
        Assert.Null(positionsCopy[0, 1].Values);

        var fromOne = (Position[])[new Position(1, [1]), new Position(2, [2])];
        Assert.Equal(new[] { 2 }, InstantiationUtil.Clone(fromOne)[1].Values);

        Array withLowerBound = Array.CreateInstance(typeof(Position), [2, 1], [5, 7]);
        withLowerBound.SetValue(new Position(3, [4]), 6, 7);
        Array boundCopy = InstantiationUtil.Clone(withLowerBound);
        Assert.Equal(new[] { 4 }, ((Position)boundCopy.GetValue(6, 7)!).Values);
        Assert.NotSame(
            ((Position)withLowerBound.GetValue(6, 7)!).Values, ((Position)boundCopy.GetValue(6, 7)!).Values);

        int[][] jagged = InstantiationUtil.Clone(new int[][] { [1], [2, 3] });
        Assert.Equal(new[] { 2, 3 }, jagged[1]);

        // an array of strings can be seen as an array of objects
        object[] strings = new string[] { "a", "b" };
        Assert.Equal(strings, InstantiationUtil.Clone(strings));
        Assert.IsType<string[]>(InstantiationUtil.Clone(strings));
    }

    [Fact]
    public void TestSharedObjects()
    {
        object[] shared =
        [
            "text", typeof(string), typeof(string).GetMethod(nameof(string.Trim), Type.EmptyTypes)!,
            CultureInfo.InvariantCulture, Encoding.UTF8, new Regex("a"), TimeZoneInfo.Utc,
            new Uri("file:///a"), NullLogger.Instance, NullLoggerFactory.Instance,
            BasicTypeInfo.IntTypeInfo, DBNull.Value,
            EqualityComparer<string>.Default, StringComparer.OrdinalIgnoreCase, Comparer<int>.Default,
            ReferenceEqualityComparer.Instance, TaskScheduler.Default,
            ImmutableList.Create(1, 2), new[] { "a" }.ToFrozenSet(), ImmutableArray.Create("a"),
        ];

        object[] copy = InstantiationUtil.Clone(shared);

        for (int i = 0; i < shared.Length - 1; i++)
        {
            Assert.Same(shared[i], copy[i]);
        }

        Assert.Equal(shared[^1], copy[^1]);
    }

    /// <summary>A struct can contain itself if there is a collection in between.</summary>
    [Fact]
    public void TestRecursiveStructs()
    {
        // nothing in such a tree can change, so it is shared
        var tree = new Tree(1, [new Tree(2, []), new Tree(3, [])]);
        Func<Tree> function = () => tree;
        Assert.Same(tree.Children, InstantiationUtil.Clone(function)().Children);
        Assert.Same(tree.Children, InstantiationUtil.Clone<object>(tree.Children));

        var parent = new Parent([new Child([], [1]), new Child([new Parent([])], [2])]);
        ImmutableArray<Child> children = parent.Children;
        ImmutableArray<Child> copies = InstantiationUtil.Clone(new Holder<Parent>(parent)).Value.Children;
        copies[0].Values.Add(3);
        Assert.Equal([1], children[0].Values);
        Assert.Equal([1, 3], copies[0].Values);
        Assert.Equal([2], copies[1].Values);
        Assert.Empty(copies[1].Parents[0].Children);
    }

    /// <summary>Each of these structs refers to a type that is even longer.</summary>
    [Fact]
    public void TestEndlessTypes()
    {
        var endless = new Endless<int>(1, [new Endless<Endless<int>>(new Endless<int>(2, []), [])]);

        Endless<int> copy = InstantiationUtil.Clone(new Holder<Endless<int>>(endless)).Value;

        Assert.Equal(1, copy.Value);
        Assert.Equal(2, copy.Next[0].Value.Value);
        Assert.Empty(copy.Next[0].Next);
    }

    [Fact]
    public void TestSerializersAreDuplicated()
    {
        var serializer = new CountingDuplicates();
        var descriptor = new ValueStateDescriptor<int>("state", serializer);

        ValueStateDescriptor<int> copy = InstantiationUtil.Clone(descriptor);

        var duplicate = Assert.IsType<CountingDuplicates>(copy.GetSerializer());
        Assert.NotSame(serializer, duplicate);
        Assert.Equal("state", copy.Name);
        Assert.Same(IntSerializer.Instance, InstantiationUtil.Clone<object>(IntSerializer.Instance));
    }

    [Fact]
    public void TestObjectsOfDotNet()
    {
        var random = new Random(5);
        random.Next();
        Random randomCopy = InstantiationUtil.Clone(random);
        Assert.Equal(random.Next(), randomCopy.Next());
        InstantiationUtil.Clone(Random.Shared).Next();

        int created = 0;
        var lazy = new Lazy<int[]>(() => [++created]);
        Lazy<int[]> lazyCopy = InstantiationUtil.Clone(lazy);
        Assert.Equal(new[] { 1 }, lazyCopy.Value);
        Assert.False(lazy.IsValueCreated);
        Assert.Equal(0, created);
        Assert.Equal(new[] { 1 }, InstantiationUtil.Clone(lazyCopy).Value);

        var builder = new StringBuilder("a");
        StringBuilder builderCopy = InstantiationUtil.Clone(builder).Append('b');
        Assert.Equal("a", builder.ToString());
        Assert.Equal("ab", builderCopy.ToString());

        var queue = new PriorityQueue<List<int>, int>([([1], 2), ([3], 1)]);
        PriorityQueue<List<int>, int> queueCopy = InstantiationUtil.Clone(queue);
        Assert.Equal([3], queueCopy.Dequeue());
        Assert.Equal(2, queue.Count);

        int offset = 1;
        IEnumerable<int> query = new[] { 1, 2, 3 }.Where(x => x > offset).Select(x => x + offset);
        IEnumerable<int> queryCopy = InstantiationUtil.Clone(query);
        offset = 100;
        Assert.Equal([3, 4], queryCopy);
        Assert.Empty(query);
        Assert.Equal(0, InstantiationUtil.Clone(CancellationToken.None).GetHashCode() * 0);
    }

    // ------------------------------------------------------------------------
    //  Hash tables (not in Java)
    // ------------------------------------------------------------------------

    /// <summary>The hash code of a key without its own <c>GetHashCode</c> depends on the object.</summary>
    [Fact]
    public void TestHashTables()
    {
        Key[] keys = [.. Enumerable.Range(0, 20).Select(i => new Key(i))];
        AssertFound(keys, keys.ToDictionary(key => key, key => key.Number), (table, key) => table[key]);
        AssertFound(
            keys, new NamedDictionary("name", keys), (table, key) => table.Name == "name" ? table[key] : -1);
        AssertFound(
            keys, new ConcurrentDictionary<Key, int>(keys.ToDictionary(key => key, key => key.Number)),
            (table, key) => table[key]);
        AssertFound(keys, new HashSet<Key>(keys), (table, key) => table.Contains(key) ? key.Number : -1);
        AssertFound(
            keys, new Hashtable(keys.ToDictionary(key => key, key => key.Number)),
            (table, key) => (int)table[key]!);
        AssertFound(
            keys, keys.ToImmutableDictionary(key => key, key => key.Number), (table, key) => table[key]);
        AssertFound(keys, keys.ToImmutableHashSet(), (table, key) => table.Contains(key) ? key.Number : -1);
        AssertFound(keys, keys.ToFrozenDictionary(key => key, key => key.Number), (table, key) => table[key]);
        AssertFound(keys, keys.ToFrozenSet(), (table, key) => table.Contains(key) ? key.Number : -1);

        // small ones are searched without a hash code
        keys = keys[..2];
        AssertFound(keys, keys.ToFrozenDictionary(key => key, key => key.Number), (table, key) => table[key]);
        AssertFound(keys, keys.ToFrozenSet(), (table, key) => table.Contains(key) ? key.Number : -1);

        static void AssertFound<TTable>(Key[] keys, TTable table, Func<TTable, Key, int> find)
        {
            (Key[] keyCopies, TTable copy) = InstantiationUtil.Clone((keys, table));
            for (int i = 0; i < keys.Length; i++)
            {
                Assert.NotSame(keys[i], keyCopies[i]);
                Assert.Equal(i, find(copy, keyCopies[i]));
                Assert.Equal(i, find(table, keys[i]));
            }

            Assert.Equal(keys.Length, ((IEnumerable)copy!).Cast<object>().Count());
        }
    }

    [Fact]
    public void TestHashTableAsKey()
    {
        var key = new Key(1);
        var inner = new HashSet<Key> { key };
        var outer = new Dictionary<HashSet<Key>, string>(HashSet<Key>.CreateSetComparer())
        {
            [inner] = "found",
        };

        (Key keyCopy, Dictionary<HashSet<Key>, string> copy) = InstantiationUtil.Clone((key, outer));

        Assert.Equal("found", copy[[keyCopy]]);
    }

    [Fact]
    public void TestComparersOfHashTables()
    {
        var original = new Dictionary<string, List<int>>(StringComparer.OrdinalIgnoreCase) { ["Key"] = [1] };

        Dictionary<string, List<int>> copy = InstantiationUtil.Clone(original);

        Assert.Equal([1], copy["KEY"]);
        Assert.NotSame(original["Key"], copy["Key"]);
        Assert.Same(StringComparer.OrdinalIgnoreCase, copy.Comparer);
        var withDefault = new Dictionary<string, int> { ["a"] = 1 };
        Assert.Same(EqualityComparer<string>.Default, InstantiationUtil.Clone(withDefault).Comparer);
    }

    // ------------------------------------------------------------------------
    //  Lambdas (not in Java)
    // ------------------------------------------------------------------------

    [Fact]
    public void TestLambdaHasItsOwnVariables()
    {
        int count = 0;
        Func<int> next = () => ++count;
        next();

        Func<int> copy = InstantiationUtil.Clone(next);

        Assert.Equal(2, copy());
        Assert.Equal(3, copy());
        Assert.Equal(1, count);
        Assert.Equal(2, next());
    }

    [Fact]
    public void TestLambdasOfOneFunctionShareTheirVariables()
    {
        int count = 0;
        Action increment = () => count++;
        Func<int> get = () => count;

        (Action incrementCopy, Func<int> getCopy) = InstantiationUtil.Clone((increment, get));
        incrementCopy();

        Assert.Equal(1, getCopy());
        Assert.Equal(0, get());
    }

    [Fact]
    public void TestDelegates()
    {
        // several methods
        var calls = new List<int>();
        Action<int> both = calls.Add;
        both += value => calls.Add(-value);
        (Action<int> bothCopy, List<int> callsCopy) = InstantiationUtil.Clone((both, calls));
        bothCopy(3);
        Assert.Equal([3, -3], callsCopy);
        Assert.Empty(calls);

        // without state
        Func<int, int> stateless = value => value + 1;
        Assert.Equal(2, InstantiationUtil.Clone(stateless)(1));
        Func<string, int> parse = int.Parse;
        Assert.Equal(5, InstantiationUtil.Clone(parse)("5"));

        // a method of a string, an extension method and a method of a struct
        Func<string, bool> contains = "abc".Contains;
        Assert.True(InstantiationUtil.Clone(contains)("b"));
        Func<IEnumerable<int>> reversed = new List<int> { 1, 2 }.AsEnumerable().Reverse;
        Assert.Equal([2, 1], InstantiationUtil.Clone(reversed)());
        Func<int> struct1 = new CounterStruct().Next;
        struct1();
        Assert.Equal(2, InstantiationUtil.Clone(struct1)());
        Assert.Equal(2, struct1());

        // a virtual method
        Func<string> name = new KeyWithName(1).ToString;
        Assert.Equal("key 1", InstantiationUtil.Clone(name)());

        // a compiled expression
        Expression<Func<int, int>> expression = value => value * 2;
        Assert.Equal(6, InstantiationUtil.Clone(expression.Compile())(3));
    }

    [Fact]
    public async Task TestKindsOfLambdas()
    {
        int offset = 10;
        Func<int, Func<int>> nested = x => () => x + offset;
        Assert.Equal(11, InstantiationUtil.Clone(nested)(1)());
        Assert.Equal(12, InstantiationUtil.Clone(nested(2))());

        Func<Task<int>> asynchronous = async () =>
        {
            await Task.Yield();
            return offset;
        };
        Assert.Equal(10, await InstantiationUtil.Clone(asynchronous)());

        int LocalFunction(int value) => value + offset;
        Func<int, int> local = LocalFunction;
        Assert.Equal(15, InstantiationUtil.Clone(local)(5));

        Func<List<int>, int> generic = InstantiationUtil.Clone(CreateGenericLambda<List<int>, int>(7));
        Assert.Equal(7, generic([]));
    }

    private static Func<TIn, TOut> CreateGenericLambda<TIn, TOut>(TOut result) => _ => result;

    // ------------------------------------------------------------------------
    //  Variables that a lambda does not use (not in Java)
    // ------------------------------------------------------------------------

    /// <summary>All lambdas of a method keep their variables in the same object.</summary>
    [Fact]
    public void TestUnusedVariable()
    {
        using var stream = new MemoryStream();
        int offset = 1;
        Func<int, int> add = value => value + offset;
        Action write = () => stream.WriteByte(1);

        Func<int, int> copy = InstantiationUtil.Clone(add);
        Assert.Equal(4, copy(3));
        Assert.DoesNotContain(
            stream, copy.Target!.GetType().GetFields().Select(variable => variable.GetValue(copy.Target)));
        Assert.Throws<InvalidProgramException>(() => InstantiationUtil.Clone(write));
        Assert.Throws<InvalidProgramException>(() => InstantiationUtil.Clone((add, write)));
        Assert.Throws<InvalidProgramException>(() => InstantiationUtil.Clone((write, add)));
        write();
        Assert.Equal(1, stream.Length);
    }

    [Fact]
    public void TestSeveralUnusedVariables()
    {
        using var stream = new MemoryStream();
        using var source = new CancellationTokenSource();
        var resources = new Dictionary<string, object> { ["a"] = "text", ["b"] = stream };
        int offset = 1;
        Func<int, int> add = value => value + offset;
        Action other = () => stream.WriteByte((byte)(source.IsCancellationRequested ? 1 : resources.Count));

        Assert.Equal(4, InstantiationUtil.Clone(add)(3));
        Assert.Throws<InvalidProgramException>(() => InstantiationUtil.Clone(other));
    }

    [Fact]
    public void TestUnusedVariableOfAnOuterScope()
    {
        using var stream = new MemoryStream();
        int outer = 1;
        Action write = () => stream.WriteByte(1);
        for (int i = 0; i < 1; i++)
        {
            int inner = 2;
            Func<int, int> add = value => value + inner + outer;
            Func<int> length = () => inner + outer + (int)stream.Length;

            Assert.Equal(6, InstantiationUtil.Clone(add)(3));
            Assert.Throws<InvalidProgramException>(() => InstantiationUtil.Clone(length));
        }

        write();
    }

    /// <summary>The variable is not used by the lambda itself, but by the code inside of it.</summary>
    [Fact]
    public void TestVariableOfNestedLambda()
    {
        using var stream = new MemoryStream();
        int offset = 1;
        Func<Func<long>> nested = () => () => stream.Length + offset;
        Func<Task<long>> asynchronous = async () =>
        {
            await Task.Yield();
            return stream.Length;
        };
        long LocalFunction() => stream.Length;
        Func<long> callsLocal = () => LocalFunction() + offset;
        IEnumerable<long> Iterator()
        {
            yield return stream.Length;
        }

        Func<IEnumerable<long>> callsIterator = () => Iterator();
        Func<long> callsGeneric = () => new[] { 1L }.Select(value => value + stream.Length).First();

        Delegate[] lambdas = [nested, asynchronous, callsLocal, callsIterator, callsGeneric];
        foreach (Delegate lambda in lambdas)
        {
            var exception = Assert.Throws<InvalidProgramException>(() => InstantiationUtil.Clone(lambda));
            Assert.Contains("'stream' holds an object of the type System.IO.MemoryStream", exception.Message);
        }

        // an iterator that has been created already
        Assert.Throws<InvalidProgramException>(() => InstantiationUtil.Clone(Iterator()));
        Func<int> unaffected = () => offset;
        Assert.Throws<InvalidProgramException>(() => InstantiationUtil.Clone((unaffected, Iterator())));
        Assert.Throws<InvalidProgramException>(() => InstantiationUtil.Clone((Iterator(), unaffected)));
        Assert.Equal(1, InstantiationUtil.Clone(unaffected)());
    }

    /// <summary>The compiler generates more than lambdas: anonymous types, delegates and switches.</summary>
    [Fact]
    public void TestUnusedVariableWithOtherGeneratedCode()
    {
        using var stream = new MemoryStream();
        int offset = 1;
        Func<string, int> lambda = text =>
        {
            var add = (ref int value, int summand = 2) => value + summand + offset;
            int number = text switch
            {
                "a" => 1,
                "b" => 2,
                "c" => 3,
                "d" => 4,
                "e" => 5,
                "f" => 6,
                "g" => 7,
                _ => 8,
            };
            var anonymous = new { Text = text, Number = number };
            Assert.Equal($"{{ Text = {text}, Number = {number} }}", anonymous.ToString());
            return add(ref number);
        };
        Action write = () => stream.WriteByte(1);

        Assert.Equal(7, InstantiationUtil.Clone(lambda)("d"));
        write();
    }

    [Fact]
    public void TestUnusedVariableInGenericMethod() => CheckUnusedVariableInGenericMethod("text");

    private static void CheckUnusedVariableInGenericMethod<T>(T value)
    {
        using var stream = new MemoryStream();
        Func<T> get = () => value;
        Func<Func<(T, long)>> both = () => () => (value, stream.Length);

        Assert.Equal(value, InstantiationUtil.Clone(get)());
        Assert.Throws<InvalidProgramException>(() => InstantiationUtil.Clone(both));
    }

    // ------------------------------------------------------------------------
    //  Error messages (not in Java)
    // ------------------------------------------------------------------------

    [Fact]
    public void TestMessageForField()
    {
        using var stream = new MemoryStream();
        var list = new List<object?> { "a", new Holder { Value = stream } };
        var function = new HoldingFunction { Resource = list };

        var exception = Assert.Throws<InvalidProgramException>(() => InstantiationUtil.Clone(function));

        Assert.Equal(
            $"Each parallel instance of an operator needs its own copy of a function, but the class "
                + $"{typeof(HoldingFunction)} can't be copied, because 'Resource[...].Value' holds an object "
                + "of the type System.IO.MemoryStream. Please create such an object in the Open method of a "
                + "rich function instead, and exclude the field from the copy with [NonSerialized].",
            exception.Message);
    }

    [Fact]
    public void TestMessageForArray()
    {
        using var stream = new MemoryStream();
        var function = new HoldingFunction { Resource = new object?[] { "a", stream } };

        var exception = Assert.Throws<InvalidProgramException>(() => InstantiationUtil.Clone(function));

        Assert.Contains(
            "because 'Resource[1]' holds an object of the type System.IO.MemoryStream.", exception.Message);
    }

    [Fact]
    public void TestMessageForLambda()
    {
        using var stream = new MemoryStream();
        Func<long> length = () => stream.Length;

        var exception = Assert.Throws<InvalidProgramException>(() => InstantiationUtil.Clone(length));

        Assert.Equal(
            "Each parallel instance of an operator needs its own copy of a function, but the lambda in "
                + $"{typeof(ObjectCopierTest)}.{nameof(TestMessageForLambda)} can't be copied, because "
                + "'stream' holds an object of the type System.IO.MemoryStream. Please create such an object "
                + "in the Open method of a rich function instead.",
            exception.Message);
    }

    [Fact]
    public void TestMessageForVariableOfAnOuterScope()
    {
        using var stream = new MemoryStream();
        for (int i = 0; i < 1; i++)
        {
            int inner = 2;
            Func<long> length = () => inner + stream.Length;

            // the path starts at the lambda
            var exception = Assert.Throws<InvalidProgramException>(
                () => InstantiationUtil.Clone(new HoldingFunction { Resource = length }));

            Assert.Contains(
                "because 'stream' holds an object of the type System.IO.MemoryStream.", exception.Message);
        }
    }

    [Fact]
    public void TestMessageForLocalFunction()
    {
        using var stream = new MemoryStream();
        long GetLength() => stream.Length;
        Func<long> length = GetLength;

        var exception = Assert.Throws<InvalidProgramException>(() => InstantiationUtil.Clone(length));

        Assert.Contains(
            $"but the local function GetLength in {typeof(ObjectCopierTest)}."
                + $"{nameof(TestMessageForLocalFunction)} can't be copied, because 'stream' holds an object "
                + "of the type System.IO.MemoryStream.",
            exception.Message);
    }

    [Fact]
    public void TestMessageForCapturedObject()
    {
        IMapFunction<int, int> map = new NestedNonCopyableMapCreator(1).GetMap();

        var exception = Assert.Throws<InvalidProgramException>(() => InstantiationUtil.Clone(map));

        Assert.EndsWith(
            "because 'this._outer._stream' holds an object of the type System.IO.MemoryStream. Please create "
                + "such an object in the Open method of a rich function instead. If the lambda only needs "
                + "other fields of its object, assign them to local variables first and use those in the "
                + "lambda.",
            exception.Message);
    }

    [Fact]
    public void TestMessageForCapturedObjectAndVariable()
    {
        Func<int> lambda = new CapturingClass().Create(1);

        var exception = Assert.Throws<InvalidProgramException>(() => InstantiationUtil.Clone(lambda));

        Assert.Contains(
            $"but the lambda in {typeof(CapturingClass)}.Create can't be copied, because 'this._streams[1]' "
                + "holds an object of the type System.IO.MemoryStream.",
            exception.Message);
        Assert.Contains("If the lambda only needs other fields", exception.Message);

        Func<int> method = new CapturingClass().GetCount;
        exception = Assert.Throws<InvalidProgramException>(() => InstantiationUtil.Clone(method));
        Assert.Contains(
            $"but the method {typeof(CapturingClass)}.GetCount can't be copied, because 'this._streams[1]' ",
            exception.Message);
        Assert.EndsWith("in the Open method of a rich function instead.", exception.Message);

        int LocalFunction() => method();
        Func<int> local = LocalFunction;
        exception = Assert.Throws<InvalidProgramException>(() => InstantiationUtil.Clone(local));
        Assert.Contains($"the method {typeof(CapturingClass)}.GetCount can't be copied", exception.Message);
    }

    [Fact]
    public void TestMessageForObjectItself()
    {
        using var stream = new MemoryStream();
        var exception = Assert.Throws<InvalidProgramException>(() => InstantiationUtil.Clone(stream));
        Assert.Equal(
            "An object of the type System.IO.MemoryStream can't be copied. Please create such an object in "
                + "the Open method of a rich function instead.",
            exception.Message);

        Action<byte> write = stream.WriteByte;
        exception = Assert.Throws<InvalidProgramException>(() => InstantiationUtil.Clone(write));
        Assert.Contains(
            "but the method System.IO.MemoryStream.WriteByte can't be copied, because it holds an object of "
                + "the type System.IO.MemoryStream.",
            exception.Message);
    }

    [Fact]
    public void TestResources()
    {
        using var timer = new Timer(_ => { });
        using var semaphore = new SemaphoreSlim(1);
        using var source = new CancellationTokenSource();
        using var client = new HttpClient();
        using var threadLocal = new ThreadLocal<int>();
        using var derived = new DerivedStream();
        object[] resources =
        [
            timer, semaphore, source, source.Token, client, threadLocal, derived, Thread.CurrentThread,
            Task.CompletedTask, new TaskCompletionSource(), new WeakReference(this),
            new TransientStruct { Kept = [1], Pointer = 5 },
        ];
        foreach (object resource in resources)
        {
            var exception = Assert.Throws<InvalidProgramException>(
                () => InstantiationUtil.Clone(new HoldingFunction { Resource = resource }));
            Assert.Contains("because 'Resource", exception.Message);
        }

        // an own class can be disposed as well, if everything in it can be copied
        Assert.NotNull(InstantiationUtil.Clone(new DisposableFunction()));
    }

    /// <summary>A weak reference releases its native handle as soon as it is garbage. If there was a second
    /// object with the same handle, even for a moment, .NET would use the handle for something else while the
    /// original object still needs it.</summary>
    [Fact]
    public void TestFailedCopyDoesNotReleaseResourcesOfOriginal()
    {
        object target = new();
        var reference = new WeakReference(target);
        var genericReference = new WeakReference<object>(target);
        var derivedReference = new DerivedReference(target);
        var table = new ConditionalWeakTable<object, string> { { target, "value" } };
        var owner = new ResourceOwner(new MemoryStream());
        Assert.All(
            new object[] { reference, genericReference, derivedReference, table, owner },
            resource => Assert.Throws<InvalidProgramException>(() => InstantiationUtil.Clone(resource)));

        CollectGarbage();
        Assert.Same(target, reference.Target);
        Assert.True(genericReference.TryGetTarget(out object? genericTarget));
        Assert.Same(target, genericTarget);
        Assert.Same(target, derivedReference.Target);
        Assert.True(table.TryGetValue(target, out string? value));
        Assert.Equal("value", value);
        Assert.True(owner.Resource.CanRead);
    }

    /// <summary>A complete copy is finalized like any other object.</summary>
    [Fact]
    public void TestCopyIsFinalized()
    {
        var original = new FinalizableFunction();
        CopyAndForget(original);

        CollectGarbage();
        Assert.Equal(1, FinalizableFunction.NumFinalized);
        GC.KeepAlive(original);

        [MethodImpl(MethodImplOptions.NoInlining)]
        static void CopyAndForget(FinalizableFunction original) =>
            Assert.NotSame(original, InstantiationUtil.Clone(original));
    }

    /// <summary>Collects all objects that nobody needs any more. An object with a finalizer is only
    /// collected in the second round.</summary>
    private static void CollectGarbage()
    {
        for (int i = 0; i < 2; i++)
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
        }
    }

    // ------------------------------------------------------------------------
    //  Classes for the tests
    // ------------------------------------------------------------------------

    private sealed class LambdaMap(Func<int, int> map) : IMapFunction<int, int>
    {
        public int Map(int value) => map(value);
    }

    private sealed class NonCopyableMapCreator(int add)
    {
        private readonly MemoryStream _stream = new();

        public IMapFunction<int, int> GetMap()
        {
            int offset = add;
            Action write = () => _stream.WriteByte((byte)offset);
            write();
            return new LambdaMap(value => value + offset);
        }
    }

    private sealed class CopyableMapCreator(int add)
    {
        public IMapFunction<int, int> GetMap() => new LambdaMap(value => value + add);
    }

    private sealed class NestedCopyableMapCreator
    {
        private readonly int _add;
        private readonly InnerMapCreator _inner;

        public NestedCopyableMapCreator(int add)
        {
            _add = add;
            _inner = new InnerMapCreator(this);
        }

        public IMapFunction<int, int> GetMap() => _inner.GetMap();

        private sealed class InnerMapCreator(NestedCopyableMapCreator outer)
        {
            public IMapFunction<int, int> GetMap() => new LambdaMap(value => value + outer._add);
        }
    }

    private sealed class NestedNonCopyableMapCreator
    {
        private readonly MemoryStream _stream = new();
        private readonly int _add;
        private readonly InnerMapCreator _inner;

        public NestedNonCopyableMapCreator(int add)
        {
            _add = add;
            _inner = new InnerMapCreator(this);
        }

        public IMapFunction<int, int> GetMap() => _inner.GetMap();

        private sealed class InnerMapCreator
        {
            private readonly NestedNonCopyableMapCreator _outer;

            public InnerMapCreator(NestedNonCopyableMapCreator outer) => _outer = outer;

            public IMapFunction<int, int> GetMap() => new LambdaMap(value => value + _outer._add);
        }
    }

    private sealed class CapturingClass
    {
        private readonly MemoryStream?[] _streams = [null, new MemoryStream()];

        public Func<int> Create(int offset) => () => _streams.Length + offset;

        public int GetCount() => _streams.Length;
    }

    private sealed class WrapperMapFunction(IMapFunction<int, int> inner) : IMapFunction<int, int>
    {
        public int Map(int value) => inner.Map(value);
    }

    private sealed class ComplexMap : IMapFunction<int, int>
    {
        [NonSerialized]
        private readonly IMapFunction<int, int> _map2;
        private readonly LocalMap _map4;

        public ComplexMap(IMapFunction<int, int> map2)
        {
            _map2 = map2;
            _map4 = new LocalMap(map2);
        }

        public int Map(int value)
        {
            Assert.Null(_map2);
            return _map4.Map(value);
        }

        private sealed class LocalMap(IMapFunction<int, int> map4) : IMapFunction<int, int>
        {
            public int Map(int value) => map4.Map(value + 1);
        }
    }

    private sealed class RecursiveClass(RecursiveClass? recurse)
    {
        public RecursiveClass? Recurse { get; } = recurse;
    }

    private sealed class NestedSelfReferencing
    {
        public NestedSelfReferencing() => Cycle = () => this;

        public Func<NestedSelfReferencing> Cycle { get; }
    }

    private struct Position(int row, int[] values)
    {
        public int Row { get; } = row;

        public int[] Values { get; } = values;
    }

    private sealed record Holder<T>(T Value);

    private readonly record struct Tree(int Value, ImmutableList<Tree> Children);

    private readonly struct Endless<T>(T value, ImmutableList<Endless<Endless<T>>> next)
    {
        public T Value { get; } = value;

        public ImmutableList<Endless<Endless<T>>> Next { get; } = next;
    }

    private readonly record struct Parent(ImmutableArray<Child> Children);

    private readonly record struct Child(ImmutableList<Parent> Parents, List<int> Values);

    private sealed class CountingFunction(string name) : IMapFunction<int, int>
    {
        public string Name { get; } = name;

        public int Count { get; private set; }

        public List<int> Seen { get; } = [];

        public HashSet<string> Tags { get; } = [];

        public Position Position { get; init; }

        public int Map(int value)
        {
            Count++;
            Seen.Add(value);
            return value;
        }
    }

    private struct TransientStruct
    {
        public int[]? Kept;

        [NonSerialized]
        public int[]? Dropped;

        public nint Pointer;
    }

    private struct CachedNumber
    {
        public int Number;

        [NonSerialized]
        public int Square;
    }

    private abstract class WithHiddenField
    {
        [NonSerialized]
        private string? _hidden;

        public void SetHidden(string hidden) => _hidden = hidden;

        public string? GetHidden() => _hidden;
    }

    private sealed class WithTransientFields : WithHiddenField
    {
        public string? Kept;

        [NonSerialized]
        public int Number;

        public TransientStruct Struct;

        public CachedNumber Cached;

        [field: NonSerialized]
        public string? Text { get; set; }
    }

    private sealed class RichFunction : AbstractRichFunction
    {
    }

    private sealed class HoldingFunction : AbstractRichFunction
    {
        public object? Resource { get; init; }
    }

    private sealed class Holder
    {
        public object? Value { get; init; }
    }

    private sealed class DisposableFunction : AbstractRichFunction, IDisposable
    {
        public List<int> Values { get; } = [];

        public void Dispose()
        {
        }
    }

    private sealed class DerivedStream : MemoryStream
    {
    }

    private sealed class DerivedReference(object target) : WeakReference(target)
    {
    }

    /// <summary>Owns a resource, and releases it at the latest when it is garbage.</summary>
    private sealed class ResourceOwner(Stream resource)
    {
        ~ResourceOwner() => Resource.Dispose();

        public Stream Resource { get; } = resource;
    }

    private sealed class FinalizableFunction : AbstractRichFunction
    {
        private static int _numFinalized;

        ~FinalizableFunction() => Interlocked.Increment(ref _numFinalized);

        public static int NumFinalized => Volatile.Read(ref _numFinalized);

        public List<int> Values { get; } = [];
    }

    private sealed class Key(int number)
    {
        public int Number { get; } = number;
    }

    private sealed class KeyWithName(int number)
    {
        public override string ToString() => "key " + number.ToString(CultureInfo.InvariantCulture);
    }

    private sealed class NamedDictionary : Dictionary<Key, int>
    {
        public NamedDictionary(string name, Key[] keys)
            : base(keys.ToDictionary(key => key, key => key.Number)) => Name = name;

        public string Name { get; }
    }

    private struct CounterStruct
    {
        private int _count;

        public int Next() => ++_count;
    }

    private sealed class CountingDuplicates : TypeSerializerSingleton<int>
    {
        public override bool IsImmutableType => true;

        public override int Length => 4;

        public override TypeSerializerSingleton<int> Duplicate() => new CountingDuplicates();

        public override int CreateInstance() => 0;

        public override int Copy(int from) => from;

        public override int Copy(int from, int reuse) => from;

        public override void Serialize(int record, IDataOutputView target) => target.WriteInt(record);

        public override int Deserialize(IDataInputView source) => source.ReadInt();

        public override int Deserialize(int reuse, IDataInputView source) => source.ReadInt();

        public override void Copy(IDataInputView source, IDataOutputView target) =>
            target.WriteInt(source.ReadInt());

        public override TypeSerializerSnapshot<int> SnapshotConfiguration() =>
            IntSerializer.Instance.SnapshotConfiguration();
    }
}
