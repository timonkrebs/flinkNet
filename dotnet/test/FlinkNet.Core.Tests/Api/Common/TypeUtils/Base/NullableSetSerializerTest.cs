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
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.TypeUtils;
using Xunit;
using static FlinkNet.Tests.Api.Common.TypeUtils.SerializerTestUtils;

namespace FlinkNet.Tests.Api.Common.TypeUtils.Base;

/// <summary>A test for the serializer of <see cref="NullableSetTypeInfo{T}"/>.</summary>
public class NullableSetSerializerTest : SerializerTestBase<ISet<long?>?>
{
    protected override TypeSerializer<ISet<long?>?> CreateSerializer() =>
        new NullableSetTypeInfo<long?>().CreateSerializer(new SerializerConfigImpl())!;

    protected override int ExpectedLength => -1;

    protected override ISet<long?>?[] GetTestData()
    {
        var rnd = new Random(123654789);
        return
        [
            // null set
            null,

            // empty sets
            new SortedSet<long?>(),
            new HashSet<long?>(),

            // single element sets
            new SortedSet<long?> { 55L },
            new HashSet<long?> { 12345L },

            // longer sets with null value
            Enumerable.Range(0, 100).Select(_ => (long?)rnd.NextInt64()).Append(null).ToHashSet(),
        ];
    }

    protected override bool DeepEquals(ISet<long?>? expected, ISet<long?>? actual) =>
        expected is null ? actual is null : actual is not null && expected.SetEquals(actual);

    /// <summary>These are the bytes that Java writes.</summary>
    [Fact]
    public void TestFormat()
    {
        TypeSerializer<ISet<int?>> serializer =
            new NullableSetTypeInfo<int?>().CreateSerializer(new SerializerConfigImpl());

        Assert.Equal(
            "0000000002010000000002",
            Convert.ToHexString(Write(serializer, new HashSet<int?> { null, 2 })));
        Assert.Equal("01", Convert.ToHexString(Write(serializer, null!)));
    }
}
