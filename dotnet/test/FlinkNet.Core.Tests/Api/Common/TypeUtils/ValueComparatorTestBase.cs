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
using FlinkNet.Core.Memory;
using FlinkNet.Types;
using Xunit;

namespace FlinkNet.Tests.Api.Common.TypeUtils;

/// <summary>
/// Test base for the comparators of the mutable <see cref="IValue"/> types. It adds to
/// <see cref="ComparatorTestBase{T}"/> that the reference is independent of the caller's
/// instance and of serialized comparisons.
/// </summary>
public abstract class ValueComparatorTestBase<T> : ComparatorTestBase<T>
    where T : class, ICopyableValue<T>
{
    /// <summary>Callers reuse mutable values, so the comparator must keep its own copy.</summary>
    [Fact]
    public void TestReferenceIsACopy()
    {
        T[] data = GetSortedTestData();
        TypeComparator<T> comparator = CreateComparator(true);

        T reused = data[0].Copy();
        comparator.SetReference(reused);
        data[1].CopyTo(reused);

        Assert.True(comparator.EqualToReference(data[0]));
        Assert.False(comparator.EqualToReference(data[1]));
    }

    /// <summary>In Java, compareSerialized overwrites the reference with the first record (see
    /// the PORT NOTE on the comparator).</summary>
    [Fact]
    public void TestCompareSerializedKeepsTheReference()
    {
        T[] data = GetSortedTestData();
        TypeComparator<T> comparator = CreateComparator(true);
        comparator.SetReference(data[0]);

        Assert.Equal(0, comparator.CompareSerialized(Serialized(data[1]), Serialized(data[1])));

        Assert.True(comparator.EqualToReference(data[0]));
    }

    [Fact]
    public void TestHashAndKeyDirection()
    {
        foreach (T value in GetSortedTestData())
        {
            Assert.Equal(value.GetHashCode(), CreateComparator(true).Hash(value));
        }
        Assert.False(CreateComparator(true).InvertNormalizedKey);
        Assert.True(CreateComparator(false).InvertNormalizedKey);
        Assert.True(CreateComparator(false).Duplicate().InvertNormalizedKey);
    }

    private DataInputDeserializer Serialized(T value)
    {
        var output = new DataOutputSerializer(16);
        CreateSerializer().Serialize(value, output);
        return new DataInputDeserializer(output.GetCopyOfBuffer());
    }
}
