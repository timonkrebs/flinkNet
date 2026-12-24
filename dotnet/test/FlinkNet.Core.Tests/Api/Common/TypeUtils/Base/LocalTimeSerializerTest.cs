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
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Common.TypeUtils.Base;
using Xunit;
using static FlinkNet.Tests.Api.Common.TypeUtils.SerializerTestUtils;

namespace FlinkNet.Tests.Api.Common.TypeUtils.Base;

/// <summary>A test for the <see cref="LocalTimeSerializer"/>.</summary>
public class LocalTimeSerializerTest : NullSupportingSerializerTestBase<TimeOnly>
{
    protected override TypeSerializer<TimeOnly> CreateSerializer() => new LocalTimeSerializer();

    protected override int ExpectedLength => 7;

    protected override TimeOnly ExpectedInstance => TimeOnly.MinValue;

    protected override TimeOnly[] GetTestData() =>
    [
        TimeOnly.MinValue,
        new(2, 42, 25),
        new(14, 15, 59),
        new(18, 0, 45),
        new(18, 0, 45, 999, 999),
        TimeOnly.MaxValue,
    ];

    protected override (TimeOnly? Value, string Data)[] GetSerializedData() =>
    [
        (null, "80800080000000"),
        (TimeOnly.MinValue, "00000000000000"),
        (Parse("10:15:30.1234567"), "0A0F1E075BCCBC"),
        (TimeOnly.MaxValue, "173B3B3B9AC99C"),
    ];

    /// <summary>.NET has no time between two multiples of 100 ns.</summary>
    [Fact]
    public void TestNanosecondsAreDropped() =>
        Assert.Equal(
            Parse("23:59:59.9999999"),
            Read(CreateSerializer(), Convert.FromHexString("173B3B3B9AC9FF")));

    [Theory]
    [InlineData("18000000000000")] // 24 hours
    [InlineData("0000003B9ACA00")] // 1,000,000,000 nanoseconds
    [InlineData("000000FFFFFFFF")]
    public void TestInvalidTime(string data) =>
        Assert.Throws<ArgumentOutOfRangeException>(
            () => Read(CreateSerializer(), Convert.FromHexString(data)));

    private static TimeOnly Parse(string text) =>
        TimeOnly.Parse(text, CultureInfo.InvariantCulture);
}
