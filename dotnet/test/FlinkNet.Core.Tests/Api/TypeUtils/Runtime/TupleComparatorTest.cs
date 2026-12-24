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

using System.Globalization;
using System.Numerics;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Api.Tuples;
using FlinkNet.Api.TypeUtils.Runtime;
using FlinkNet.Core.Memory;
using FlinkNet.Tests.Api.Common.TypeUtils;
using FlinkNet.Types;
using Xunit;

namespace FlinkNet.Tests.Api.TypeUtils.Runtime;

/// <summary>What the Java tests of the <see cref="TupleComparator{T}"/> leave out. The expected
/// hashes and normalized keys come from Flink's own class.</summary>
public class TupleComparatorTest
{
    private static readonly TypeSerializer[] Serializers =
        [IntSerializer.Instance, StringSerializer.Instance, LongSerializer.Instance];

    private static readonly Tuple3<int?, string, long> Record = new(3, "ab", 5L);

    private static TupleComparator<Tuple3<int?, string, long>> CreateComparator(
        params (int Position, TypeComparator Comparator)[] keys) =>
        new(
            Array.ConvertAll(keys, key => key.Position),
            Array.ConvertAll(keys, key => key.Comparator),
            Serializers);

    private static IntComparator Int(bool ascending = true) => new(ascending);

    private static LongComparator Long(bool ascending = true) => new(ascending);

    private static StringComparator String(bool ascending = true) => new(ascending);

    [Fact]
    public void TestEqualToReference()
    {
        TupleComparator<Tuple3<int?, string, long>> comparator =
            CreateComparator((2, Long()), (0, Int()));
        comparator.SetReference(Record);

        Assert.True(comparator.EqualToReference(new(3, "not a key", 5L)));
        Assert.False(comparator.EqualToReference(new(4, "ab", 5L)));
        Assert.False(comparator.EqualToReference(new(3, "ab", 6L)));
    }

    // ------------------------------------------------------------------------
    //  Hashing: it decides the partition of a record, so it must be the same as in Java
    // ------------------------------------------------------------------------

    [Fact]
    public void TestHash()
    {
        TupleComparator<Tuple3<int?, string, long>> allFields =
            CreateComparator((0, Int()), (1, String()), (2, Long()));

        Assert.Equal(245298, CreateComparator((1, String()), (0, Int())).Hash(Record));
        Assert.Equal(324179, allFields.Hash(Record));
        Assert.Equal(-2065379748, allFields.Hash(new(int.MaxValue, "hello world", long.MinValue + 7)));

        // the salt starts over after 32 keys
        var manyKeys = CreateComparator(Enumerable.Repeat((0, (TypeComparator)Int()), 34).ToArray());
        Assert.Equal(-984429320, manyKeys.Hash(Record));
    }

    [Fact]
    public void TestHashOfNestedKey()
    {
        var nested = new TupleComparator<Tuple2<int, string>>(
            [1, 0], [String(), Int()], [IntSerializer.Instance, StringSerializer.Instance]);
        var comparator = new TupleComparator<Tuple2<long, Tuple2<int, string>>>(
            [1, 0], [nested, Long()], []);

        Assert.Equal(19378551, comparator.Hash(new(9L, new(3, "ab"))));
    }

    // ------------------------------------------------------------------------
    //  Normalized keys
    // ------------------------------------------------------------------------

    [Fact]
    public void TestNormalizedKeyOfSeveralFields()
    {
        TupleComparator<Tuple3<int?, string, long>> intLong = CreateComparator((0, Int()), (2, Long()));

        AssertNormalizedKey(intLong, 12, inverted: false, prefixOnly: false);
        Assert.True(intLong.IsNormalizedKeyPrefixOnly(11));
        Assert.Equal("55800000555555555555555555555555", NormalizedKey(intLong, 1, 3));
        Assert.Equal("55800000038000555555555555555555", NormalizedKey(intLong, 1, 6));
        Assert.Equal("55800000038000000000000005555555", NormalizedKey(intLong, 1, 12));
        // the bytes after the last key are left alone
        Assert.Equal("55800000038000000000000005555555", NormalizedKey(intLong, 1, 14));

        AssertNormalizedKey(
            CreateComparator((0, Int(false)), (2, Long(false))), 12, inverted: true, prefixOnly: false);
    }

    [Fact]
    public void TestNormalizedKeyOfUnlimitedLength()
    {
        TupleComparator<Tuple3<int?, string, long>> intString = CreateComparator((0, Int()), (1, String()));

        AssertNormalizedKey(intString, int.MaxValue, inverted: false, prefixOnly: true);
        Assert.Equal("80000003616200000055555555555555", NormalizedKey(intString, 0, 9));

        AssertNormalizedKey(
            CreateComparator((1, String()), (0, Int())), int.MaxValue, inverted: false, prefixOnly: true);
        // this comparator considers its key complete if it has int.MaxValue bytes
        AssertNormalizedKey(
            new TupleComparator<Tuple1<StringValue>>([0], [new ValueComparator<StringValue>(true)], []),
            int.MaxValue,
            inverted: false,
            prefixOnly: true);
    }

    /// <summary>The normalized key ends before the first field that sorts in the other direction or
    /// has no normalized key.</summary>
    [Fact]
    public void TestNormalizedKeyOfLeadingFieldsOnly()
    {
        TupleComparator<Tuple3<int?, string, long>> ascendingDescending =
            CreateComparator((0, Int()), (2, Long(false)));
        AssertNormalizedKey(ascendingDescending, 4, inverted: false, prefixOnly: true);
        Assert.Equal("80000003555555555555555555555555", NormalizedKey(ascendingDescending, 0, 9));

        AssertNormalizedKey(
            CreateComparator((0, Int(false)), (2, Long())), 4, inverted: true, prefixOnly: true);
        AssertNormalizedKey(
            CreateComparator((0, Int()), (1, new DoubleComparator(true)), (0, Int())),
            4,
            inverted: false,
            prefixOnly: true);

        TupleComparator<Tuple3<int?, string, long>> none =
            CreateComparator((1, new DoubleComparator(true)), (0, Int()));
        Assert.False(none.SupportsNormalizedKey);
        Assert.True(none.IsNormalizedKeyPrefixOnly(16));
    }

    /// <summary>The normalized key also ends after a field whose own normalized key does not decide
    /// its order. The bytes of the next field would decide before the rest of this one.</summary>
    [Fact]
    public void TestNormalizedKeyEndsAfterIncompleteField()
    {
        // the normalized key of the nested tuple lacks its double
        var nested = new TupleComparator<Tuple2<int, double>>(
            [0, 1], [Int(), new DoubleComparator(true)], []);

        AssertNormalizedKey(
            new TupleComparator<Tuple2<Tuple2<int, double>, long>>([0], [nested], []),
            4,
            inverted: false,
            prefixOnly: true);
        AssertNormalizedKey(
            new TupleComparator<Tuple2<Tuple2<int, double>, long>>([0, 1], [nested, Long()], []),
            4,
            inverted: false,
            prefixOnly: true);
        AssertNormalizedKey(
            new TupleComparator<Tuple2<Tuple2<int, double>, long>>([1, 0], [Long(), nested], []),
            12,
            inverted: false,
            prefixOnly: true);

        // 1.4 and 1.5 have the same normalized key, so that of the int must not decide their order
        AssertNormalizedKey(
            new TupleComparator<Tuple2<decimal, int>>([0, 1], [new BigDecComparator(true), Int()], []),
            5,
            inverted: false,
            prefixOnly: true);
    }

    private static void AssertNormalizedKey(
        TypeComparator original, int length, bool inverted, bool prefixOnly)
    {
        foreach (TypeComparator comparator in new[] { original, original.Duplicate() })
        {
            Assert.True(comparator.SupportsNormalizedKey);
            Assert.Equal(length, comparator.NormalizeKeyLen);
            Assert.Equal(inverted, comparator.InvertNormalizedKey);
            Assert.Equal(prefixOnly, comparator.IsNormalizedKeyPrefixOnly(length));
        }
    }

    private static string NormalizedKey(
        TypeComparator<Tuple3<int?, string, long>> comparator, int offset, int numBytes)
    {
        byte[] buffer = new byte[16];
        Array.Fill(buffer, (byte)0x55);
        comparator.PutNormalizedKey(Record, MemorySegmentFactory.Wrap(buffer), offset, numBytes);
        return Convert.ToHexString(buffer);
    }

    // ------------------------------------------------------------------------
    //  Records without the key
    // ------------------------------------------------------------------------

    [Fact]
    public void TestNullKey()
    {
        AssertNullKey(0, CreateComparator((0, Int())), new(null, "ab", 5L));
        AssertNullKey(1, CreateComparator((0, Int()), (1, String())), new(3, null, 5L));

        static void AssertNullKey(
            int field,
            TupleComparator<Tuple3<int?, string, long>> comparator,
            Tuple3<int?, string, long> record)
        {
            comparator.SetReference(Record);
            var target = MemorySegmentFactory.AllocateUnpooledSegment(16);
            Action[] operations =
            [
                () => comparator.Hash(record),
                () => comparator.EqualToReference(record),
                () => comparator.Compare(Record, record),
                () => comparator.Compare(record, Record),
                () => comparator.PutNormalizedKey(record, target, 0, 16),
                () => comparator.SetReference(record),
            ];
            foreach (Action operation in operations)
            {
                Assert.Equal(field, Assert.Throws<NullKeyFieldException>(operation).FieldNumber);
            }
        }
    }

    /// <summary>A null record is a mistake of the caller, not a null key.</summary>
    [Fact]
    public void TestNullRecord()
    {
        TupleComparator<Tuple3<int?, string, long>> comparator = CreateComparator((0, Int()));

        Assert.Throws<ArgumentNullException>(() => comparator.Hash(null!));
        Assert.Throws<ArgumentNullException>(() => comparator.Compare(Record, null!));
        Assert.Throws<ArgumentNullException>(() => comparator.ExtractKeys(null!, new object[1], 0));
    }

    [Fact]
    public void TestNullKeyInSerializedRecord()
    {
        TupleComparator<Tuple3<int?, string, long>> comparator =
            CreateComparator((2, Long()), (1, String()));

        var exception = Assert.Throws<NullKeyFieldException>(
            () => comparator.CompareSerialized(Serialize(Record), Serialize(new(3, null, 5L))));

        Assert.Equal(1, exception.FieldNumber);
        Assert.True(
            comparator.CompareSerialized(Serialize(Record), Serialize(new(3, null, 4L))) > 0,
            "The null must not matter if an earlier key decides.");
        Assert.Equal(0, comparator.CompareSerialized(Serialize(Record), Serialize(Record)));

        static IDataInputView Serialize(Tuple3<int?, string, long> record)
        {
            var output = new DataOutputSerializer(16);
            TupleSerializer<Tuple3<int?, string, long>>.ForFields(Serializers).Serialize(record, output);
            return new DataInputDeserializer(output.GetCopyOfBuffer());
        }
    }

    /// <summary>A nullable decimal can be serialized if it is null, but as in Java, it cannot be a
    /// key.</summary>
    [Fact]
    public void TestNullForValueTypeInSerializedRecord()
    {
        TypeSerializer[] serializers = [BigIntSerializer.Instance, BigDecSerializer.Instance];
        var comparator = new TupleComparator<Tuple2<BigInteger?, decimal?>>(
            [1], [new BigDecComparator(true)], serializers);

        // both records are read to the key, whichever of them has the null
        Assert.Equal(0, comparator.CompareSerialized(Serialize(new(1, 5m)), Serialize(new(null, 5m))));
        Assert.Equal(0, comparator.CompareSerialized(Serialize(new(null, 5m)), Serialize(new(1, 5m))));
        AssertNullKey(new(1, null), new(1, 5m));
        AssertNullKey(new(1, 5m), new(1, null));
        AssertNullKey(new(1, null), new(1, null));
        Assert.Equal(0, comparator.CompareSerialized(Serialize(new(1, 5m)), Serialize(new(1, 5m))));

        void AssertNullKey(Tuple2<BigInteger?, decimal?> first, Tuple2<BigInteger?, decimal?> second)
        {
            Assert.Equal(
                1,
                Assert.Throws<NullKeyFieldException>(() => comparator.Compare(first, second)).FieldNumber);
            Assert.Equal(
                1,
                Assert.Throws<NullKeyFieldException>(
                    () => comparator.CompareSerialized(Serialize(first), Serialize(second))).FieldNumber);
        }

        IDataInputView Serialize(Tuple2<BigInteger?, decimal?> record) =>
            new DataInputDeserializer(SerializerTestUtils.Write(
                TupleSerializer<Tuple2<BigInteger?, decimal?>>.ForFields(serializers), record));
    }

    /// <summary>The position in the nested tuple is reported if that tuple has a null key.</summary>
    [Fact]
    public void TestNullInNestedKey()
    {
        var nested = new TupleComparator<Tuple2<int, string>>([1], [String()], []);
        var comparator = new TupleComparator<Tuple3<int, long, Tuple2<int, string>>>([2], [nested], []);

        Assert.Equal(
            2, Assert.Throws<NullKeyFieldException>(() => comparator.Hash(new(1, 2L, null))).FieldNumber);
        Assert.Equal(
            1,
            Assert.Throws<NullKeyFieldException>(
                () => comparator.Hash(new(1, 2L, new(3, null)))).FieldNumber);
    }

    [Theory]
    [InlineData(3)]
    [InlineData(-1)]
    [InlineData(FlinkNet.Api.Tuples.Tuple.MaxArity)]
    public void TestMissingKeyField(int position)
    {
        TupleComparator<Tuple3<int?, string, long>> comparator = CreateComparator((position, Int()));
        var target = MemorySegmentFactory.AllocateUnpooledSegment(16);
        byte[] zeros = new byte[16];
        Action[] operations =
        [
            () => comparator.Hash(Record),
            () => comparator.SetReference(Record),
            () => comparator.EqualToReference(Record),
            () => comparator.Compare(Record, Record),
            () => comparator.PutNormalizedKey(Record, target, 0, 16),
            () => comparator.CompareSerialized(
                new DataInputDeserializer(zeros), new DataInputDeserializer(zeros)),
        ];
        foreach (Action operation in operations)
        {
            Assert.Equal(
                position, Assert.Throws<KeyFieldOutOfBoundsException>(operation).FieldNumber);
        }
    }

    /// <summary>A duplicate can be used by another thread, so it must not use the stateful serializers
    /// of the original.</summary>
    [Fact]
    public void TestDuplicateHasItsOwnSerializers()
    {
        var serializer = new RecordingSerializer<IntValue>((value, number) => value.SetValue(number));
        var original = new TupleComparator<Tuple1<IntValue>>(
            [0], [new IntValueComparator(true)], [serializer]);
        TypeComparator<Tuple1<IntValue>> duplicate = original.Duplicate();

        Assert.True(duplicate.CompareSerialized(Input(1), Input(2)) < 0);
        Assert.Empty(serializer.Calls);
        Assert.True(original.CompareSerialized(Input(1), Input(2)) < 0);
        Assert.NotEmpty(serializer.Calls);
    }

    /// <summary>Sorting compares many serialized records, so the comparator always reads them into the
    /// same objects. A null cannot be reused.</summary>
    [Fact]
    public void TestCompareSerializedReusesObjects()
    {
        var serializer = new RecordingSerializer<IntValue>((value, number) => value.SetValue(number));
        var comparator = new TupleComparator<Tuple1<IntValue>>(
            [0], [new IntValueComparator(true)], [serializer]);

        Assert.True(comparator.CompareSerialized(Input(1), Input(2)) < 0);
        Assert.True(comparator.CompareSerialized(Input(3), Input(2)) > 0);
        Assert.Equal(["create", "create", "reuse", "reuse", "reuse", "reuse"], serializer.Calls);

        Assert.Throws<NullKeyFieldException>(() => comparator.CompareSerialized(Input(0), Input(2)));
        Assert.Throws<NullKeyFieldException>(() => comparator.CompareSerialized(Input(1), Input(0)));
        serializer.Calls.Clear();
        Assert.True(comparator.CompareSerialized(Input(1), Input(2)) < 0);
        Assert.Equal(["reuse", "new"], serializer.Calls);
    }

    private static IDataInputView Input(byte value) => new DataInputDeserializer([0, 0, 0, value]);

    /// <summary>Serialized records can only be compared if there are serializers for all fields up to
    /// the last key.</summary>
    [Fact]
    public void TestMissingSerializer()
    {
        var comparator = new TupleComparator<Tuple2<int, long>>(
            [0, 1], [Int(), Long()], [IntSerializer.Instance]);

        Assert.True(comparator.CompareSerialized(Input(1), Input(2)) < 0);
        Assert.Equal(
            1,
            Assert.Throws<KeyFieldOutOfBoundsException>(
                () => comparator.CompareSerialized(Input(1), Input(1))).FieldNumber);
    }

    /// <summary>The comparator of a base class can compare what the serializer of a subclass reads. As in
    /// Java, it is an error if the types do not fit at all.</summary>
    [Fact]
    public void TestSerializerOfAnotherType()
    {
        TypeSerializer serializer = TupleSerializer<NamedTuple>.ForFields(IntSerializer.Instance);
        var ofBaseClass = new TupleComparator<Tuple1<int>>([0], [Int()], []);
        var comparator = new TupleComparator<Tuple1<NamedTuple>>([0], [ofBaseClass], [serializer]);
        var mismatch = new TupleComparator<Tuple1<NamedTuple>>([0], [Long()], [serializer]);

        Assert.True(comparator.CompareSerialized(Input(1), Input(2)) < 0);
        Assert.True(comparator.CompareSerialized(Input(2), Input(1)) > 0);
        Assert.Equal(0, comparator.CompareSerialized(Input(2), Input(2)));
        Assert.Throws<InvalidCastException>(() => mismatch.CompareSerialized(Input(1), Input(2)));
    }

    // ------------------------------------------------------------------------
    //  Key extraction
    // ------------------------------------------------------------------------

    /// <summary>Unlike all other operations, the extraction accepts null keys.</summary>
    [Fact]
    public void TestExtractKeys()
    {
        var nested = new TupleComparator<Tuple2<int, string>>([1, 0], [String(), Int()], []);
        var longComparator = Long();
        var comparator = new TupleComparator<Tuple2<Tuple2<int, string>, long>>(
            [1, 0], [longComparator, nested], []);
        object?[] keys = new object?[4];

        Assert.Equal(3, comparator.ExtractKeys(Tuple2.Of(Tuple2.Of(3, (string?)null), 5L), keys, 1));

        Assert.Equal([null, 5L, null, 3], keys);
        Assert.Equal(
            [longComparator, .. nested.GetFlatComparators()], comparator.GetFlatComparators());
    }

    // ------------------------------------------------------------------------
    //  Comparators of the fields
    // ------------------------------------------------------------------------

    [Fact]
    public void TestInvalidComparators()
    {
        Assert.Throws<ArgumentException>(
            () => new TupleComparator<Tuple1<int>>([0, 0], [Int()], [IntSerializer.Instance]));

        CultureInfo previous = CultureInfo.CurrentCulture;
        CultureInfo.CurrentCulture = new CultureInfo("fi-FI"); // has another minus sign
        try
        {
            var exception = Assert.Throws<ArgumentException>(
                () => new TupleComparator<Tuple1<int>>(
                    [0], [new FaultyComparator(-1)], [IntSerializer.Instance]));
            Assert.EndsWith("invalid length for the normalized key: -1", exception.Message);
        }
        finally
        {
            CultureInfo.CurrentCulture = previous;
        }
    }

    /// <summary>An error in the comparator of a field is not reported as a null key.</summary>
    [Fact]
    public void TestErrorInComparatorOfField()
    {
        var comparator = new TupleComparator<Tuple1<int>>(
            [0], [new FaultyComparator(4)], [IntSerializer.Instance]);
        Assert.Throws<NullReferenceException>(() => comparator.Hash(new Tuple1<int>(1)));

        TupleComparator<Tuple3<int?, string, long>> withoutReference = CreateComparator((1, String()));
        Assert.Throws<InvalidOperationException>(
            () => withoutReference.CompareToReference(withoutReference));
    }

    private sealed class NamedTuple : Tuple1<int>;

    private sealed class FaultyComparator(int normalizeKeyLen) : BasicTypeComparator<int>(true)
    {
        public override bool SupportsNormalizedKey => true;

        public override int NormalizeKeyLen => normalizeKeyLen;

        protected override int CompareValues(int first, int second) => throw new NullReferenceException();

        protected override int JavaHashCode(int value) => throw new NullReferenceException();

        public override int CompareSerialized(IDataInputView firstSource, IDataInputView secondSource) =>
            throw new NullReferenceException();

        public override bool IsNormalizedKeyPrefixOnly(int keyBytes) => true;

        public override void PutNormalizedKey(int record, MemorySegment target, int offset, int numBytes) =>
            throw new NullReferenceException();

        public override TypeComparator<int> Duplicate() => this;
    }
}
