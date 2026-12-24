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
using Xunit;
using static FlinkNet.Tests.Api.Common.TypeUtils.SerializerTestUtils;

namespace FlinkNet.Tests.Api.Common.TypeUtils.Base;

/// <summary>A test for the <see cref="BigDecSerializer"/>.</summary>
public class BigDecSerializerTest : NullSupportingSerializerTestBase<decimal>
{
    protected override TypeSerializer<decimal> CreateSerializer() => new BigDecSerializer();

    protected override int ExpectedLength => -1;

    protected override decimal ExpectedInstance => decimal.Zero;

    protected override decimal[] GetTestData() =>
    [
        decimal.Zero,
        decimal.One,
        10m,
        0.7415640365283817m,
        874597969.1234123413478523985m,
        -1.444m,
        -10000.888m,
        1.50m,
        0.00m,
        decimal.MaxValue,
        decimal.MinValue,
        1e-28m,
    ];

    // trailing zeros are preserved
    protected override bool DeepEquals(decimal expected, decimal actual) =>
        decimal.GetBits(expected).SequenceEqual(decimal.GetBits(actual));

    protected override (decimal? Value, string Data)[] GetSerializedData() =>
    [
        (null, "00000000"),
        (0m, "0000000100000000"),
        (0.0m, "0000000100000001"),
        (1m, "0000000200000000"),
        (10m, "0000000300000000"),
        (1.5m, "000000050F00000001"),
        (1.50m, "00000006009600000002"),
        (-1.5m, "00000005F100000001"),
        (100m, "000000056400000000"),
        (100.00m, "00000006271000000002"),
        (128m, "00000006008000000000"),
        (-128m, "000000058000000000"),
        (-129m, "00000006FF7F00000000"),
        (4294967296.1m, "000000090A0000000100000001"),
        (18446744073709551616m, "0000000D01000000000000000000000000"),
        (decimal.MaxValue, "0000001100FFFFFFFFFFFFFFFFFFFFFFFF00000000"),
        (-7922816251426433759354.3950335m, "00000011FF00000000000000000000000100000007"),
    ];

    /// <summary>In .NET, zero can be negative, but it is not visible.</summary>
    [Fact]
    public void TestNegativeZero() =>
        Assert.Equal("0000000100000002", Convert.ToHexString(Write(CreateSerializer(), -0.00m)));

    /// <summary>A <c>BigDecimal</c> can have more digits than a decimal.</summary>
    [Theory]
    [InlineData("000000110100000000000000000000000000000000")] // 2^96
    [InlineData("00000011FF00000000000000000000000000000000")] // -2^96
    [InlineData("00000012010000000000000000000000000000000000")] // 2^104
    [InlineData("00000015010000000000000000000000000000000000000000")] // 2^128
    [InlineData("000000020000001D")] // 1E-29
    [InlineData("00000002FFFFFFFF")] // 1E+1
    [InlineData("000000040000000000")] // no digits
    public void TestNumberThatDoesNotFit(string data)
    {
        var exception = Assert.Throws<IOException>(
            () => Read(CreateSerializer(), Convert.FromHexString(data)));

        Assert.Equal("The serialized number does not fit into a System.Decimal.", exception.Message);
    }

    /// <summary>The digits have the same form as an integer.</summary>
    [Fact]
    public void TestDigitsHaveFormOfBigInteger()
    {
        decimal value = 1;
        while (value < decimal.MaxValue / 7)
        {
            value *= 7;
            foreach (decimal number in new[] { value, -value, value - 1, 1 - value })
            {
                Assert.Equal(
                    [.. Write(BigIntSerializer.Instance, new(number)), 0, 0, 0, 0],
                    Write(CreateSerializer(), number));
            }
        }
    }
}
