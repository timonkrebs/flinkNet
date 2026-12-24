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
using FlinkNet.Api.Common.TypeUtils.Base.Arrays;
using FlinkNet.Util;
using Xunit;
using static FlinkNet.Tests.Api.Common.TypeUtils.SerializerTestUtils;

namespace FlinkNet.Tests.Api.Common.TypeUtils.Base.Arrays;

/// <summary>A test for the <see cref="StringArraySerializer"/>.</summary>
public class StringArraySerializerTest : SerializerTestBase<string?[]>
{
    protected override TypeSerializer<string?[]> CreateSerializer() => new StringArraySerializer();

    protected override int ExpectedLength => -1;

    protected override bool DeepEquals(string?[] expected, string?[] actual) =>
        expected.SequenceEqual(actual);

    protected override string?[][] GetTestData()
    {
        var random = new Random(289347567);
        return
        [
            ["a", "", "bcd", "jbmbmner8 jhk hj \n \t üäßß@µ", "", "non-empty"],
            [
                "a", null, "", null, "bcd", null, "jbmbmner8 jhk hj \n \t üäßß@µ", null, "", null,
                "non-empty",
            ],
            [CreateLongString(), CreateLongString(), CreateLongString(), CreateLongString()],
            [
                CreateLongString(), "", CreateLongString(), null, CreateLongString(), null, "",
                CreateLongString(), "", null,
            ],
        ];

        string CreateLongString() => StringUtils.GetRandomString(random, 10000, 1024 * 128);
    }

    [Fact]
    public void TestArrayTypeIsMutable()
    {
        TypeSerializer<string?[]> serializer = CreateSerializer();
        Assert.False(serializer.IsImmutableType);

        string?[] array = ["a", null];
        string?[] copy = serializer.Copy(array);
        array[0] = "b";
        Assert.Equal(new[] { "a", null }, copy);
    }

    /// <summary>The expected data is that of Java.</summary>
    [Fact]
    public void TestFormat() =>
        Assert.Equal(
            "000000040261000102AC41",
            Convert.ToHexString(Write(CreateSerializer(), ["a", null, "", "€"])));

    [Fact]
    public void TestNull()
    {
        Assert.Throws<ArgumentNullException>(() => Write(CreateSerializer(), null!));
        Assert.Throws<ArgumentNullException>(() => CreateSerializer().Copy(null!));
    }
}
