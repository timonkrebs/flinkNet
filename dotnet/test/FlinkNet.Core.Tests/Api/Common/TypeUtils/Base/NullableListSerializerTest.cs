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
using FlinkNet.Api.TypeUtils;
using Xunit;
using static FlinkNet.Tests.Api.Common.TypeUtils.SerializerTestUtils;

namespace FlinkNet.Tests.Api.Common.TypeUtils.Base;

/// <summary>A test for the serializer of <see cref="NullableListTypeInfo{T}"/>.</summary>
public class NullableListSerializerTest : SerializerTestBase<IList<long?>?>
{
    protected override TypeSerializer<IList<long?>?> CreateSerializer() =>
        new NullableListTypeInfo<long?>().CreateSerializer(new SerializerConfigImpl())!;

    protected override int ExpectedLength => -1;

    protected override IList<long?>?[] GetTestData()
    {
        var rnd = new Random(123654789);
        return
        [
            // null list
            null,

            // empty lists
            Array.Empty<long?>(),
            new List<long?>(),

            // single element lists
            new long?[] { 55L },
            new List<long?> { 777888L },

            // longer list with null value
            Enumerable.Range(0, 100).Select(_ => (long?)rnd.NextInt64()).Append(null).ToList(),
        ];
    }

    protected override bool DeepEquals(IList<long?>? expected, IList<long?>? actual) =>
        expected is null ? actual is null : actual is not null && expected.SequenceEqual(actual);

    /// <summary>These are the bytes that Java writes.</summary>
    [Fact]
    public void TestFormat()
    {
        TypeSerializer<IList<int?>> serializer =
            new NullableListTypeInfo<int?>().CreateSerializer(new SerializerConfigImpl());

        Assert.Equal(
            "0000000002000000000101", Convert.ToHexString(Write(serializer, new List<int?> { 1, null })));
        Assert.Equal("01", Convert.ToHexString(Write(serializer, null!)));
    }

    /// <summary>A nested list already accepts null, so it does not get another null flag.</summary>
    [Fact]
    public void TestNestedList()
    {
        var typeInfo =
            new NullableListTypeInfo<IList<int>>(new NullableListTypeInfo<int>(BasicTypeInfo.IntTypeInfo));
        TypeSerializer<IList<IList<int>>> serializer = typeInfo.CreateSerializer(new SerializerConfigImpl());
        IList<IList<int>> list = [[1], null!, []];

        byte[] data = Write(serializer, list);

        Assert.Equal("000000000300000000010000000001010000000000", Convert.ToHexString(data));
        Assert.Equal(list, Read(serializer, data));
    }
}
