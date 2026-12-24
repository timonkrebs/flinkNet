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
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Core.Memory;
using Xunit;

namespace FlinkNet.Tests.Api.Common.TypeUtils;

/// <summary>Creates and uses comparators.</summary>
internal static class ComparatorTestUtils
{
    /// <summary>
    /// Creates a comparator for the fields that expressions such as <c>Customer.Name</c> refer to.
    ///
    /// <para>PORT NOTE: the Java tests use <c>ExpressionKeys</c>, which is not ported yet.</para>
    /// </summary>
    public static TypeComparator<T> CreateComparator<T>(params string[] keys) =>
        CreateComparator<T>(Array.ConvertAll(keys, key => (key, true)));

    /// <inheritdoc cref="CreateComparator{T}(string[])"/>
    public static TypeComparator<T> CreateComparator<T>(params (string Expression, bool Ascending)[] keys)
    {
        var info = (CompositeType<T>)TypeInformation.Of<T>();
        (int Position, bool Ascending)[] fields = keys
            .SelectMany(
                key => info.GetFlatFields(key.Expression), (key, field) => (field.Position, key.Ascending))
            .ToArray();
        return info.CreateComparator(
            Array.ConvertAll(fields, field => field.Position),
            Array.ConvertAll(fields, field => field.Ascending),
            0,
            new ExecutionConfig());
    }

    /// <summary>Checks the properties of a normalized key.</summary>
    /// <param name="comparator">The comparator that creates it.</param>
    /// <param name="length">The length of the normalized key.</param>
    /// <param name="isPrefixOnly">Whether different records can have the same normalized key.</param>
    public static void AssertNormalizedKeyProperties(
        TypeComparator comparator, int length, bool isPrefixOnly = false)
    {
        Assert.True(comparator.SupportsNormalizedKey);
        Assert.False(comparator.InvertNormalizedKey);
        Assert.Equal(length, comparator.NormalizeKeyLen);
        Assert.Equal(isPrefixOnly, comparator.IsNormalizedKeyPrefixOnly(length));
        Assert.True(comparator.IsNormalizedKeyPrefixOnly(length - 1));
    }

    /// <summary>Writes a normalized key, and checks that nothing is written around it.</summary>
    public static string GetNormalizedKey<T>(TypeComparator<T> comparator, T record, int numBytes)
    {
        byte[] buffer = new byte[numBytes + 2];
        Array.Fill(buffer, (byte)0xAB);
        comparator.PutNormalizedKey(record, MemorySegmentFactory.Wrap(buffer), 1, numBytes);
        Assert.Equal((0xAB, 0xAB), (buffer[0], buffer[^1]));
        return Convert.ToHexString(buffer, 1, numBytes);
    }
}
