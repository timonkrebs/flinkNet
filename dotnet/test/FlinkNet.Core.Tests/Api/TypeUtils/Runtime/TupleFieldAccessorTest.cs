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

using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Api.Common.TypeUtils.Base.Arrays;
using FlinkNet.Api.Tuples;
using FlinkNet.Api.TypeUtils.Runtime;
using FlinkNet.Core.Memory;
using FlinkNet.Types;
using Xunit;
using Tuple = FlinkNet.Api.Tuples.Tuple;

namespace FlinkNet.Tests.Api.TypeUtils.Runtime;

/// <summary>
/// The serializer and the comparator of tuples read and write the members of the tuple class. These
/// tests are about tuples for which that would be wrong, or is not enough.
/// </summary>
public class TupleFieldAccessorTest
{
    private static readonly TypeSerializer[] Serializers =
        [IntSerializer.Instance, StringSerializer.Instance];

    /// <summary>A subclass inherits the members.</summary>
    [Fact]
    public void TestSubclass()
    {
        AssertSerializerAndComparatorWork<NamedTuple>(expectedBytes: [0, 0, 0, 5, 2, 97]);
        AssertSerializerAndComparatorWork<Tuple2<int, string>>(expectedBytes: [0, 0, 0, 5, 2, 97]);
        AssertSerializerAndComparatorWork<Tuple2<int?, string>>(expectedBytes: [0, 0, 0, 5, 2, 97]);
        AssertSerializerAndComparatorWork<Tuple2<object, object>>(expectedBytes: [0, 0, 0, 5, 2, 97]);
    }

    /// <summary>Tuples can keep their fields somewhere else, so only their methods find them.</summary>
    [Fact]
    public void TestTupleWithoutMembers() =>
        AssertSerializerAndComparatorWork<ArrayTuple>(expectedBytes: [0, 0, 0, 5, 2, 97]);

    /// <summary>The methods of a tuple can return something else than its members contain.</summary>
    [Fact]
    public void TestTupleWithItsOwnMethods()
    {
        // the member contains the negated number
        AssertSerializerAndComparatorWork<NegatingTuple>(expectedBytes: [0, 0, 0, 5, 2, 97]);

        // a tuple can also override only one of the methods
        var negatedWhenRead = new NegatingGetterTuple { F0 = 5, F1 = "a" };
        Assert.Equal(
            [255, 255, 255, 251, 2, 97],
            Serialize(TupleSerializer<NegatingGetterTuple>.ForFields(Serializers), negatedWhenRead));
        NegatingSetterTuple negatedWhenWritten = TupleSerializer<NegatingSetterTuple>
            .ForFields(Serializers)
            .Deserialize(new DataInputDeserializer([0, 0, 0, 5, 2, 97]));
        Assert.Equal(-5, negatedWhenWritten.F0);
    }

    /// <summary>Serialized records contain what <c>GetField</c> returned. To compare them, the methods of
    /// the tuple must not change these values once more.</summary>
    [Fact]
    public void TestCompareSerializedTuplesWithTheirOwnMethods()
    {
        // GetField returns -5 and -6
        AssertOrder(1, new NegatingGetterTuple { F0 = 5 }, new NegatingGetterTuple { F0 = 6 });
        // GetField returns 5 and 6
        AssertOrder(-1, new NegatingSetterTuple { F0 = 5 }, new NegatingSetterTuple { F0 = 6 });

        static void AssertOrder<T>(int expected, T first, T second)
            where T : Tuple, new()
        {
            TupleSerializer<T> serializer = TupleSerializer<T>.ForFields(Serializers);
            var comparator = new TupleComparator<T>([0], [new IntComparator(true)], Serializers);

            Assert.Equal(expected, comparator.Compare(first, second));
            Assert.Equal(
                expected,
                comparator.CompareSerialized(
                    new DataInputDeserializer(Serialize(serializer, first)),
                    new DataInputDeserializer(Serialize(serializer, second))));
        }
    }

    private static void AssertSerializerAndComparatorWork<T>(byte[] expectedBytes)
        where T : Tuple, new()
    {
        T tuple = Create(5, "a");
        T larger = Create(5, "b");
        T smaller = Create(-5, "c");

        // serializer
        TupleSerializer<T> serializer = TupleSerializer<T>.ForFields(Serializers);
        byte[] bytes = Serialize(serializer, tuple);
        Assert.Equal(expectedBytes, bytes);

        AssertCopy(serializer.Copy(tuple));
        AssertCopy(serializer.Copy(tuple, Create(6, "z")));
        AssertCopy(serializer.Deserialize(new DataInputDeserializer(bytes)));
        AssertCopy(serializer.Deserialize(Create(6, "z"), new DataInputDeserializer(bytes)));

        T instance = serializer.CreateInstance();
        Assert.Equal(0, instance.GetField<int>(0));
        Assert.Equal("", instance.GetField<string>(1));

        // comparator
        var comparator = new TupleComparator<T>(
            [0, 1], [new IntComparator(true), new StringComparator(true)], Serializers);
        comparator.SetReference(tuple);
        Assert.True(comparator.EqualToReference(Create(5, "a")));
        Assert.False(comparator.EqualToReference(larger));
        Assert.True(comparator.Compare(tuple, larger) < 0);
        Assert.True(comparator.Compare(tuple, smaller) > 0);
        Assert.True(comparator.CompareSerialized(Input(tuple), Input(larger)) < 0);
        Assert.True(comparator.CompareSerialized(Input(tuple), Input(smaller)) > 0);
        Assert.Equal(0, comparator.CompareSerialized(Input(tuple), Input(tuple)));

        T Create(int first, string second)
        {
            var created = new T();
            created.SetField(first, 0);
            created.SetField(second, 1);
            return created;
        }

        void AssertCopy(T copy)
        {
            Assert.IsType<T>(copy);
            Assert.NotSame(tuple, copy);
            Assert.Equal(5, copy.GetField<int>(0));
            Assert.Equal("a", copy.GetField<string>(1));
        }

        IDataInputView Input(T record) => new DataInputDeserializer(Serialize(serializer, record));
    }

    /// <summary>As in Java, the serializer always creates tuples of its own class.</summary>
    [Fact]
    public void TestCopyOfSubclassInstance()
    {
        var serializer = TupleSerializer<Tuple2<int, IntValue>>.ForFields(
            IntSerializer.Instance, IntValueSerializer.Instance);
        var tuple = new TupleWithExtraField { F0 = 5, F1 = new IntValue(6), Extra = 7 };

        Tuple2<int, IntValue> copy = serializer.Copy(tuple);

        Assert.IsType<Tuple2<int, IntValue>>(copy);
        Assert.Equal(5, copy.F0);
        Assert.Equal(new IntValue(6), copy.F1);
        Assert.NotSame(tuple.F1, copy.F1);

        TupleWithExtraField ownCopy = TupleSerializer<TupleWithExtraField>
            .ForFields(IntSerializer.Instance, IntValueSerializer.Instance)
            .Copy(tuple);
        Assert.Equal(0, ownCopy.Extra);
        Assert.Equal(new IntValue(6), ownCopy.F1);
        Assert.NotSame(tuple.F1, ownCopy.F1);
    }

    /// <summary>As in Java, a value that does not fit the serializer or comparator is an error. It must
    /// not be treated like a null.</summary>
    [Fact]
    public void TestValueOfAnotherType()
    {
        var serializer = TupleSerializer<Tuple1<object>>.ForFields(IntValueSerializer.Instance);
        var comparator = new TupleComparator<Tuple1<object>>([0], [new IntValueComparator(true)], []);
        var tuple = new Tuple1<object>("not an IntValue");

        Assert.Throws<InvalidCastException>(() => Serialize(serializer, tuple));
        Assert.Throws<InvalidCastException>(() => serializer.Copy(tuple));
        Assert.Throws<InvalidCastException>(
            () => serializer.Copy(tuple, new Tuple1<object>(new IntValue(1))));
        Assert.Throws<InvalidCastException>(
            () => serializer.Copy(new Tuple1<object>(new IntValue(1)), tuple));
        Assert.Throws<InvalidCastException>(() => comparator.Hash(tuple));

        Assert.Throws<NullFieldException>(() => Serialize(serializer, new Tuple1<object>(null)));
        Assert.Throws<NullKeyFieldException>(() => comparator.Hash(new Tuple1<object>(null)));
    }

    /// <summary>A null in a field of type object is found, although the serializer and the comparator
    /// are for a type without null.</summary>
    [Fact]
    public void TestNullForTypeWithoutNull()
    {
        var serializer = TupleSerializer<Tuple1<object>>.ForFields(IntSerializer.Instance);
        var comparator = new TupleComparator<Tuple1<object>>([0], [new IntComparator(true)], []);
        var tuple = new Tuple1<object>(null);

        Assert.Null(serializer.Copy(tuple).F0);
        Assert.Null(serializer.Copy(tuple, new Tuple1<object>(1)).F0);
        Assert.Throws<NullFieldException>(() => Serialize(serializer, tuple));
        Assert.Throws<NullKeyFieldException>(() => comparator.Hash(tuple));
    }

    /// <summary>Some serializers can write null for a value type. The type of the field does not have to be
    /// nullable for that.</summary>
    [Fact]
    public void TestNullInFieldOfTypeObject()
    {
        TupleSerializer<Tuple1<object>> serializer =
            TupleSerializer<Tuple1<object>>.ForFields(BigDecSerializer.Instance);
        byte[] bytes = Serialize(serializer, new Tuple1<object>(null));

        Assert.Equal([0, 0, 0, 0], bytes);
        Assert.Null(serializer.Deserialize(new DataInputDeserializer(bytes)).F0);
        Assert.Null(
            serializer.Deserialize(new Tuple1<object>(1.5m), new DataInputDeserializer(bytes)).F0);

        bytes = Serialize(serializer, new Tuple1<object>(1.5m));
        Assert.Equal(1.5m, serializer.Deserialize(new DataInputDeserializer(bytes)).F0);
    }

    /// <summary>The serializers of collections are for an interface, whatever the type of the field
    /// is.</summary>
    [Fact]
    public void TestCollections()
    {
        var serializer = TupleSerializer<Tuple3<List<int>, IEnumerable<int>, HashSet<int>>>.ForFields(
            new ListSerializer<int>(IntSerializer.Instance),
            new ListSerializer<int>(IntSerializer.Instance),
            new SetSerializer<int>(IntSerializer.Instance));
        var tuple = new Tuple3<List<int>, IEnumerable<int>, HashSet<int>>([1], new HashSet<int> { 2 }, [3]);
        byte[] data = Serialize(serializer, tuple);

        AssertCopy(serializer.Deserialize(new DataInputDeserializer(data)));
        AssertCopy(serializer.Deserialize(serializer.CreateInstance(), new DataInputDeserializer(data)));
        AssertCopy(serializer.Copy(tuple));
        AssertCopy(serializer.Copy(tuple, serializer.CreateInstance()));

        void AssertCopy(Tuple3<List<int>, IEnumerable<int>, HashSet<int>> copy)
        {
            Assert.Equal([1], copy.F0!);
            Assert.NotSame(tuple.F0, copy.F0);
            Assert.Equal([2], Assert.IsType<List<int>>(copy.F1));
            Assert.Equal([3], copy.F2!);
            Assert.NotSame(tuple.F2, copy.F2);
        }
    }

    /// <summary>The serializer of a field can create another collection than the field needs.</summary>
    [Fact]
    public void TestSerializerWithOtherCollection()
    {
        var serializer = TupleSerializer<Tuple1<List<string>>>.ForFields(
            new ConvertingSerializer<IList<string>, string[]>(StringArraySerializer.Instance!));
        byte[] data = [0, 0, 0, 2, 2, (byte)'a', 2, (byte)'b'];

        Assert.Equal(["a", "b"], serializer.Deserialize(new DataInputDeserializer(data)).F0!);
    }

    private static byte[] Serialize<T>(TypeSerializer<T> serializer, T record)
    {
        var output = new DataOutputSerializer(16);
        serializer.Serialize(record, output);
        return output.GetCopyOfBuffer();
    }

    private sealed class NamedTuple : Tuple2<int, string>;

    private sealed class TupleWithExtraField : Tuple2<int, IntValue>
    {
        public int Extra;

        public override TupleWithExtraField Copy() => new() { F0 = F0, F1 = F1, Extra = Extra };
    }

    private sealed class ArrayTuple : Tuple
    {
        private readonly object?[] _fields = new object?[2];

        public override int Arity => 2;

        public override T? GetField<T>(int pos)
            where T : default => (T?)_fields[pos];

        public override void SetField<T>(T? value, int pos)
            where T : default => _fields[pos] = value;

        public override Tuple Copy() => throw new NotSupportedException();
    }

    private sealed class NegatingTuple : Tuple2<int, string>
    {
        public override T? GetField<T>(int pos)
            where T : default => pos == 0 ? (T?)(object?)-F0 : base.GetField<T>(pos);

        public override void SetField<T>(T? value, int pos)
            where T : default => base.SetField(pos == 0 ? -(int)(object)value! : (object?)value, pos);
    }

    private sealed class NegatingGetterTuple : Tuple2<int, string>
    {
        public override T? GetField<T>(int pos)
            where T : default => pos == 0 ? (T?)(object?)-F0 : base.GetField<T>(pos);
    }

    private sealed class NegatingSetterTuple : Tuple2<int, string>
    {
        public override void SetField<T>(T? value, int pos)
            where T : default => base.SetField(pos == 0 ? -(int)(object)value! : (object?)value, pos);
    }
}
