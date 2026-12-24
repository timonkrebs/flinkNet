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

/// <summary>A test for the <see cref="TimeSpanSerializer"/>.</summary>
public class TimeSpanSerializerTest : SerializerTestBase<TimeSpan>
{
    protected override TypeSerializer<TimeSpan> CreateSerializer() => new TimeSpanSerializer();

    protected override int ExpectedLength => 8;

    protected override TimeSpan[] GetTestData() =>
    [
        TimeSpan.Zero,
        TimeSpan.FromMilliseconds(1.5),
        TimeSpan.FromDays(-10),
        new(1),
        TimeSpan.MinValue,
        TimeSpan.MaxValue,
    ];

    [Fact]
    public void TestCreateInstance()
    {
        Assert.True(CreateSerializer().IsImmutableType);
        Assert.Equal(TimeSpan.Zero, CreateSerializer().CreateInstance());
    }

    [Fact]
    public void TestSerializedFormat() =>
        Assert.Equal(
            "0000000000989680", Convert.ToHexString(Write(CreateSerializer(), TimeSpan.FromSeconds(1))));
}
