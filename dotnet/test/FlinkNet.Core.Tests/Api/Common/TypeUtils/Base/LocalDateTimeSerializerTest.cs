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

/// <summary>A test for the <see cref="LocalDateTimeSerializer"/>.</summary>
public class LocalDateTimeSerializerTest : NullSupportingSerializerTestBase<DateTime>
{
    protected override TypeSerializer<DateTime> CreateSerializer() => new LocalDateTimeSerializer();

    protected override int ExpectedLength => 14;

    protected override DateTime ExpectedInstance => DateTime.UnixEpoch;

    protected override DateTime[] GetTestData() =>
    [
        new(1970, 1, 1, 0, 0, 0),
        new(1990, 10, 14, 2, 42, 25, 123),
        new DateTime(1990, 10, 14, 2, 42, 25, 123).AddTicks(1),
        new DateTime(1990, 10, 14, 2, 42, 25, 123).AddTicks(2),
        new(2013, 8, 12, 14, 15, 59, 478, DateTimeKind.Utc),
        new(2013, 8, 12, 14, 15, 59, 479, DateTimeKind.Local),
        new(2040, 5, 12, 18, 0, 45, 999),
        DateTime.MinValue,
        DateTime.MaxValue,
    ];

    // equality in .NET ignores the kind
    protected override bool DeepEquals(DateTime expected, DateTime actual) =>
        expected == actual && expected.Kind == actual.Kind;

    protected override (DateTime? Value, string Data)[] GetSerializedData()
    {
        DateTime value = new DateTime(2026, 12, 24, 10, 15, 30).AddTicks(1234567);
        return
        [
            (null, "80000000800080800080000000 00"),
            (value, "000007EA0C180A0F1E075BCCBC 00"),
            (DateTime.SpecifyKind(value, DateTimeKind.Utc), "000007EA0C180A0F1E075BCCBC 01"),
            (DateTime.SpecifyKind(value, DateTimeKind.Local), "000007EA0C180A0F1E075BCCBC 02"),
        ];
    }

    [Theory]
    [InlineData("8000000080000A0F1E075BCCBC00")]
    [InlineData("000007EA0C188080008000000000")]
    public void TestOnlyDateOrTimeIsNull(string data)
    {
        var exception = Assert.Throws<IOException>(
            () => Read(CreateSerializer(), Convert.FromHexString(data)));

        Assert.Equal("Exactly one of date and time is null.", exception.Message);
    }

    [Fact]
    public void TestInvalidKind() =>
        Assert.Throws<ArgumentException>(
            () => Read(CreateSerializer(), Convert.FromHexString("000007EA0C180A0F1E075BCCBC03")));
}
