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

/// <summary>A test for the <see cref="GuidSerializer"/>.</summary>
public class GuidSerializerTest : SerializerTestBase<Guid>
{
    protected override TypeSerializer<Guid> CreateSerializer() => new GuidSerializer();

    protected override int ExpectedLength => 16;

    protected override Guid[] GetTestData() =>
    [
        Guid.Empty,
        Guid.Parse("f81d4fae-7dec-11d0-a765-00a0c91e6bf6"),
        Guid.Parse("0a3bd2a0-8d9f-4f6e-9a35-7c1de5a4b0c2"),
        Guid.Parse("ffffffff-ffff-ffff-ffff-ffffffffffff"),
    ];

    [Fact]
    public void TestCreateInstance()
    {
        Assert.True(CreateSerializer().IsImmutableType);
        Assert.Equal(Guid.Empty, CreateSerializer().CreateInstance());
    }

    /// <summary>The bytes are in the order of the text, which <see cref="Guid.ToByteArray()"/> does not
    /// follow.</summary>
    [Fact]
    public void TestSerializedFormat() =>
        Assert.Equal(
            "F81D4FAE7DEC11D0A76500A0C91E6BF6",
            Convert.ToHexString(Write(CreateSerializer(), GetTestData()[1])));
}
