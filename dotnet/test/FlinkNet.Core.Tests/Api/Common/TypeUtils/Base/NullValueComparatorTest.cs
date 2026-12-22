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
using FlinkNet.Core.Memory;
using FlinkNet.Types;
using Xunit;

namespace FlinkNet.Tests.Api.Common.TypeUtils.Base;

/// <summary>Tests for the <see cref="NullValueComparator"/>. Java has none, and
/// <see cref="ComparatorTestBase{T}"/> needs distinct values, which NullValue does not have.</summary>
public class NullValueComparatorTest
{
    private readonly NullValueComparator _comparator = NullValueComparator.GetInstance();

    [Fact]
    public void TestAllNullValuesAreEqual()
    {
        var first = new NullValue();
        var second = new NullValue();
        var empty = new DataInputDeserializer([]);

        _comparator.SetReference(first);
        Assert.True(_comparator.EqualToReference(second));
        Assert.Equal(0, _comparator.CompareToReference(_comparator));
        Assert.Equal(0, _comparator.Compare(first, second));
        Assert.Equal(0, _comparator.CompareSerialized(empty, empty));
        Assert.Equal(_comparator.Hash(first), _comparator.Hash(second));
    }

    [Fact]
    public void TestIsASingleton()
    {
        Assert.Same(_comparator, NullValueComparator.GetInstance());
        Assert.Same(_comparator, _comparator.Duplicate());
        Assert.Same(_comparator, Assert.Single(_comparator.GetFlatComparators()));
    }

    /// <summary>The normalized key is empty and complete; a longer key is padded with zeros.</summary>
    [Fact]
    public void TestNormalizedKeyIsEmpty()
    {
        Assert.True(_comparator.SupportsNormalizedKey);
        Assert.Equal(0, _comparator.NormalizeKeyLen);
        Assert.False(_comparator.IsNormalizedKeyPrefixOnly(0));
        Assert.False(_comparator.InvertNormalizedKey);

        byte[] buffer = [0xee, 0xee, 0xee, 0xee];
        _comparator.PutNormalizedKey(new NullValue(), MemorySegmentFactory.Wrap(buffer), 1, 2);
        Assert.Equal<byte[]>([0xee, 0, 0, 0xee], buffer);
    }

    [Fact]
    public void TestKeyExtraction()
    {
        var record = new NullValue();
        object?[] target = new object?[2];
        Assert.Equal(1, _comparator.ExtractKeys(record, target, 1));
        Assert.Same(record, target[1]);
    }
}
