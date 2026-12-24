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

/// <summary>A test for the <see cref="InstantSerializer"/>.</summary>
public class InstantSerializerTest : NullSupportingSerializerTestBase<DateTimeOffset>
{
    protected override TypeSerializer<DateTimeOffset> CreateSerializer() => new InstantSerializer();

    protected override int ExpectedLength => 14;

    protected override DateTimeOffset ExpectedInstance => DateTimeOffset.UnixEpoch;

    protected override DateTimeOffset[] GetTestData() =>
    [
        DateTimeOffset.UnixEpoch,
        DateTimeOffset.MinValue,
        DateTimeOffset.MaxValue,
        DateTimeOffset.FromUnixTimeSeconds(1534135584).AddTicks(9494),
        DateTimeOffset.FromUnixTimeSeconds(56090783),
        Parse("0001-01-01T00:00:00-14:00"),
        Parse("9999-12-31T23:59:59.9999999+14:00"),
        Parse("2026-12-24T10:15:30.1234567-03:30"),
    ];

    // equality in .NET ignores the offset
    protected override bool DeepEquals(DateTimeOffset expected, DateTimeOffset actual) =>
        expected.EqualsExact(actual);

    protected override (DateTimeOffset? Value, string Data)[] GetSerializedData() =>
    [
        (null, "800000000000000080000000 0000"),
        (Parse("2026-12-24T10:15:30.1234567Z"), "000000006B2CF0C2075BCCBC 0000"),
        (Parse("2026-12-24T11:15:30.1234567+01:00"), "000000006B2CF0C2075BCCBC 003C"),
        (Parse("2026-12-24T06:45:30.1234567-03:30"), "000000006B2CF0C2075BCCBC FF2E"),
        (Parse("1969-12-31T23:59:59.5Z"), "FFFFFFFFFFFFFFFF1DCD6500 0000"),
        (DateTimeOffset.MaxValue, "0000003AFFF4417F3B9AC99C 0000"),
    ];

    /// <summary>.NET has no time between two multiples of 100 ns.</summary>
    [Fact]
    public void TestNanosecondsAreDropped() =>
        Assert.Equal(
            DateTimeOffset.MaxValue,
            Read(CreateSerializer(), Convert.FromHexString("0000003AFFF4417F3B9AC9FF0000")));

    private static DateTimeOffset Parse(string text) =>
        DateTimeOffset.Parse(text, CultureInfo.InvariantCulture);
}
