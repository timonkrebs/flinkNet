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

using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Core.Memory;
using Xunit;
using static FlinkNet.Tests.Api.Common.TypeUtils.SerializerTestUtils;

namespace FlinkNet.Tests.Api.Common.TypeUtils.Base.Arrays;

/// <summary>
/// Tests for the comparators of <see cref="PrimitiveArrayTypeInfo{T}"/>.
///
/// <para>PORT NOTE: Java has a comparator and a test class for each primitive type. The classes below
/// have the data of these tests.</para>
/// </summary>
/// <param name="info">The type information that creates the comparator.</param>
/// <param name="example">An array.</param>
/// <param name="expectedHash">The hash of this array in Java.</param>
public abstract class PrimitiveArrayComparatorTestBase<T>(
    PrimitiveArrayTypeInfo<T[]> info, T[] example, int expectedHash) : ComparatorTestBase<T[]>
{
    protected override TypeComparator<T[]> CreateComparator(bool ascending) =>
        info.CreateComparator(ascending, null!).Duplicate();

    protected override TypeSerializer<T[]> CreateSerializer() => info.CreateSerializer(null!);

    protected override void DeepEquals(string message, T[] should, T[] actual) =>
        Assert.True(should.SequenceEqual(actual), message);

    [Fact]
    public void TestHash()
    {
        Assert.Equal(expectedHash, CreateComparator(true).Hash(example));
        Assert.Equal(expectedHash, CreateComparator(false).Hash(example));
        Assert.Equal(0, CreateComparator(true).Hash([]));
    }

    /// <summary>The duplicate of a comparator has the same reference, but a new one does not change the
    /// original.</summary>
    [Fact]
    public void TestDuplicateKeepsReference()
    {
        T[][] data = GetSortedTestData();
        TypeComparator<T[]> comparator = CreateComparator(true);
        comparator.SetReference(data[0]);

        TypeComparator<T[]> duplicate = comparator.Duplicate();
        Assert.True(duplicate.EqualToReference(data[0]));

        duplicate.SetReference(data[1]);
        Assert.True(comparator.EqualToReference(data[0]));
        Assert.False(comparator.EqualToReference(data[1]));
        Assert.False(duplicate.EqualToReference(data[0]));
    }

    [Fact]
    public void TestKeysAreArrays()
    {
        TypeComparator<T[]> comparator = CreateComparator(true);
        Assert.Same(comparator, Assert.Single(comparator.GetFlatComparators()));

        object?[] keys = new object?[1];
        Assert.Equal(1, comparator.ExtractKeys(example, keys, 0));
        Assert.Same(example, keys[0]);
    }

    [Fact]
    public void TestNoNormalizedKeys()
    {
        TypeComparator<T[]> comparator = CreateComparator(true);
        MemorySegment segment = MemorySegmentFactory.AllocateUnpooledSegment(8);

        Assert.False(comparator.SupportsNormalizedKey);
        Assert.False(comparator.SupportsSerializationWithKeyNormalization);
        Assert.Equal(0, comparator.NormalizeKeyLen);
        Assert.False(comparator.InvertNormalizedKey);
        Assert.True(CreateComparator(false).InvertNormalizedKey);
        Assert.Throws<NotSupportedException>(() => comparator.IsNormalizedKeyPrefixOnly(8));
        Assert.Throws<NotSupportedException>(() => comparator.PutNormalizedKey(example, segment, 0, 8));
        Assert.Throws<NotSupportedException>(
            () => comparator.WriteWithKeyNormalization(example, new DataOutputSerializer(8)));
        Assert.Throws<NotSupportedException>(
            () => comparator.ReadWithKeyDenormalization(example, new DataInputDeserializer([])));
    }
}

/// <inheritdoc/>
public class BooleanPrimitiveArrayComparatorTest() : PrimitiveArrayComparatorTestBase<bool>(
    PrimitiveArrayTypeInfo.BooleanPrimitiveArrayTypeInfo, [true, false, true], 3699)
{
    protected override bool[][] GetSortedTestData() =>
        [[false, false], [false, true], [false, true, true], [true]];
}

/// <inheritdoc/>
/// <remarks>Java's bytes are signed, so <c>{-1, 0}</c> comes first there.</remarks>
public class BytePrimitiveArrayComparatorTest() : PrimitiveArrayComparatorTestBase<byte>(
    PrimitiveArrayTypeInfo.BytePrimitiveArrayTypeInfo, [1, 255, 128, 127], -1)
{
    protected override byte[][] GetSortedTestData() =>
        [[], [0, 0], [0, 1], [0, 1, 2], [0, 255], [2], [127, 5], [128], [255, 0]];
}

/// <inheritdoc/>
public class SBytePrimitiveArrayComparatorTest() : PrimitiveArrayComparatorTestBase<sbyte>(
    PrimitiveArrayTypeInfo.SBytePrimitiveArrayTypeInfo, [1, -1, -128, 127], -1)
{
    protected override sbyte[][] GetSortedTestData() => [[-1, 0], [0, -1], [0, 0], [0, 1], [0, 1, 2], [2]];
}

/// <inheritdoc/>
public class ShortPrimitiveArrayComparatorTest() : PrimitiveArrayComparatorTestBase<short>(
    PrimitiveArrayTypeInfo.ShortPrimitiveArrayTypeInfo, [1, -2, 258], 257)
{
    protected override short[][] GetSortedTestData() => [[-1, 0], [0, -1], [0, 0], [0, 1], [0, 1, 2], [2]];
}

/// <inheritdoc/>
public class IntPrimitiveArrayComparatorTest() : PrimitiveArrayComparatorTestBase<int>(
    PrimitiveArrayTypeInfo.IntPrimitiveArrayTypeInfo, [1, -2, 16909060], 16909059)
{
    protected override int[][] GetSortedTestData() => [[-1, 0], [0, -1], [0, 0], [0, 1], [0, 1, 2], [2]];

    /// <summary>In Java, the difference of these elements is too large, so <c>compare</c> has the wrong
    /// sign.</summary>
    [Fact]
    public void TestLargeDifference()
    {
        TypeComparator<int[]> comparator = CreateComparator(true);

        Assert.True(comparator.Compare([int.MinValue], [1]) < 0);
        Assert.True(comparator.Compare([int.MaxValue], [-1]) > 0);
        Assert.True(CreateComparator(false).Compare([int.MinValue], [1]) > 0);
    }
}

/// <inheritdoc/>
public class LongPrimitiveArrayComparatorTest() : PrimitiveArrayComparatorTestBase<long>(
    PrimitiveArrayTypeInfo.LongPrimitiveArrayTypeInfo, [1, -2, 72623859790382856], 67372046)
{
    protected override long[][] GetSortedTestData() => [[-1, 0], [0, -1], [0, 0], [0, 1], [0, 1, 2], [2]];
}

/// <inheritdoc/>
public class FloatPrimitiveArrayComparatorTest() : PrimitiveArrayComparatorTestBase<float>(
    PrimitiveArrayTypeInfo.FloatPrimitiveArrayTypeInfo, [1.5f, -0f, float.NaN], 1065353216)
{
    protected override float[][] GetSortedTestData() => [[-1, 0], [0, -1], [0, 0], [0, 1], [0, 1, 2], [2]];
}

/// <inheritdoc/>
public class DoublePrimitiveArrayComparatorTest() : PrimitiveArrayComparatorTestBase<double>(
    PrimitiveArrayTypeInfo.DoublePrimitiveArrayTypeInfo, [1.5, -0.0, double.NaN], 1072693248)
{
    protected override double[][] GetSortedTestData() => [[-1, 0], [0, -1], [0, 0], [0, 1], [0, 1, 2], [2]];

    /// <summary>As for a single number, Java only orders -0.0, 0.0 and NaN if the arrays are not
    /// serialized.</summary>
    [Fact]
    public void TestSpecialValues()
    {
        TypeComparator<double[]> comparator = CreateComparator(true);

        Assert.True(comparator.Compare([-0.0], [0.0]) < 0);
        Assert.True(comparator.Compare([double.PositiveInfinity], [double.NaN]) < 0);
        Assert.Equal(0, CompareSerialized([-0.0], [0.0]));
        Assert.Equal(0, CompareSerialized([double.PositiveInfinity], [double.NaN]));

        int CompareSerialized(double[] first, double[] second) =>
            comparator.CompareSerialized(
                new DataInputDeserializer(Write(CreateSerializer(), first)),
                new DataInputDeserializer(Write(CreateSerializer(), second)));
    }
}

/// <inheritdoc/>
public class CharPrimitiveArrayComparatorTest() : PrimitiveArrayComparatorTestBase<char>(
    PrimitiveArrayTypeInfo.CharPrimitiveArrayTypeInfo, ['a', '€'], 8461)
{
    protected override char[][] GetSortedTestData() =>
    [
        [(char)0, (char)5],
        [(char)1, (char)0],
        [(char)1, (char)1],
        [(char)1, (char)2],
        [(char)1, (char)2, (char)3],
        [(char)2],
    ];

    /// <summary>The comparator does not read more of the serialized arrays than it needs.</summary>
    [Fact]
    public void TestCompareSerializedStopsEarly()
    {
        var first = new DataInputDeserializer(Write(CreateSerializer(), ['a', 'b', 'c']));
        var second = new DataInputDeserializer(Write(CreateSerializer(), ['a', 'x']));

        Assert.True(CreateComparator(true).CompareSerialized(first, second) < 0);
        Assert.Equal(sizeof(char), first.Available);
        Assert.Equal(0, second.Available);
    }
}
