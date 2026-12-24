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

/// <summary>
/// A test for the serializer of <see cref="NullableMapTypeInfo{TKey, TValue}"/>.
///
/// <para>PORT NOTE: Java's test data also has a null key, which .NET's dictionaries do not
/// allow.</para>
/// </summary>
public class NullableMapSerializerTest : SerializerTestBase<IDictionary<long, string?>?>
{
    protected override TypeSerializer<IDictionary<long, string?>?> CreateSerializer() =>
        new NullableMapTypeInfo<long, string?>(BasicTypeInfo.LongTypeInfo, BasicTypeInfo.StringTypeInfo!)
            .CreateSerializer(new SerializerConfigImpl())!;

    protected override int ExpectedLength => -1;

    protected override IDictionary<long, string?>?[] GetTestData()
    {
        var rnd = new Random(123654789);
        return
        [
            // null map
            null,

            // empty maps
            new Dictionary<long, string?>(),
            new SortedDictionary<long, string?>(),

            // single element maps
            new SortedDictionary<long, string?> { [0L] = "hello" },
            new Dictionary<long, string?> { [12345L] = "12345L" },

            // longer map with null value
            Enumerable.Range(0, 100).ToDictionary(
                _ => rnd.NextInt64(), i => i == 50 ? null : rnd.NextInt64().ToString()),
        ];
    }

    protected override bool DeepEquals(
        IDictionary<long, string?>? expected, IDictionary<long, string?>? actual) =>
        expected is null
            ? actual is null
            : actual is not null
                && expected.OrderBy(entry => entry.Key).SequenceEqual(actual.OrderBy(entry => entry.Key));

    /// <summary>These are the bytes that Java writes.</summary>
    [Fact]
    public void TestFormat()
    {
        TypeSerializer<IDictionary<int, int?>> serializer =
            new NullableMapTypeInfo<int, int?>().CreateSerializer(new SerializerConfigImpl());

        Assert.Equal(
            "00000000020000000002010000000003" + "0000000004",
            Convert.ToHexString(Write(serializer, new Dictionary<int, int?> { [2] = null, [3] = 4 })));
        Assert.Equal("01", Convert.ToHexString(Write(serializer, null!)));
    }

    [Fact]
    public void TestNullKeyIsRejected()
    {
        TypeSerializer<IDictionary<string, int>> serializer =
            new NullableMapTypeInfo<string, int>().CreateSerializer(new SerializerConfigImpl());
        TypeSerializer<IDictionary<int, int>> serializerForValueType =
            new NullableMapTypeInfo<int, int>().CreateSerializer(new SerializerConfigImpl());
        byte[] data = [0, 0, 0, 0, 1, 1, 0, 0, 0, 0, 5];

        var exception = Assert.Throws<IOException>(() => Read(serializer, data));
        Assert.Contains("contains a null key", exception.Message);
        exception = Assert.Throws<IOException>(() => Read(serializerForValueType, data));
        Assert.Contains("the non-nullable value type System.Int32", exception.Message);
    }
}
