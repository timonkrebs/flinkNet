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
using Xunit;
using static FlinkNet.Tests.Api.Common.TypeUtils.SerializerTestUtils;

namespace FlinkNet.Tests.Api.Common.TypeUtils.Base;

/// <summary>A test for the <see cref="BigIntSerializer"/>.</summary>
public class BigIntSerializerTest : NullSupportingSerializerTestBase<BigInteger>
{
    protected override TypeSerializer<BigInteger> CreateSerializer() => new BigIntSerializer();

    protected override int ExpectedLength => -1;

    protected override BigInteger ExpectedInstance => BigInteger.Zero;

    protected override BigInteger[] GetTestData() =>
    [
        BigInteger.Zero,
        BigInteger.One,
        10,
        BigInteger.Pow(3, 630),
        Parse("8745979691234123413478523984729447"),
        -1,
        -10000,
    ];

    protected override (BigInteger? Value, string Data)[] GetSerializedData() =>
    [
        (null, "00000000"),
        (0, "00000001"),
        (1, "00000002"),
        (10, "00000003"),
        (2, "0000000502"),
        (-1, "00000005FF"),
        (127, "000000057F"),
        (128, "000000060080"),
        (-128, "0000000580"),
        (-129, "00000006FF7F"),
        (long.MaxValue, "0000000C7FFFFFFFFFFFFFFF"),
        (long.MinValue, "0000000C8000000000000000"),
        (Parse("1267650600228229401496703217721"), "0000001110000000000000000000003039"),
        (Parse("-1267650600228229401496703217721"), "00000011EFFFFFFFFFFFFFFFFFFFFFCFC7"),
    ];

    /// <summary>Java only writes the short form for its constants, for example not for
    /// <c>new BigInteger("10")</c>.</summary>
    [Theory]
    [InlineData("0000000500", 0)]
    [InlineData("0000000501", 1)]
    [InlineData("000000050A", 10)]
    public void TestLongFormOfConstants(string data, int expected) =>
        Assert.Equal(expected, Read(CreateSerializer(), Convert.FromHexString(data)));

    [Theory]
    [InlineData("00000004")]
    [InlineData("FFFFFFFF00")]
    public void TestLengthWithoutDigits(string data)
    {
        var exception = Assert.Throws<IOException>(
            () => Read(CreateSerializer(), Convert.FromHexString(data)));

        Assert.Equal("The serialized number has no digits.", exception.Message);
    }

    private static BigInteger Parse(string number) => BigInteger.Parse(number, CultureInfo.InvariantCulture);
}
