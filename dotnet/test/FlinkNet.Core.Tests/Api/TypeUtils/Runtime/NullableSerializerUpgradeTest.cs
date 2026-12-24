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
using FlinkNet.Api.TypeUtils.Runtime;
using FlinkNet.Tests.Api.Common.TypeUtils;
using Xunit;

namespace FlinkNet.Tests.Api.TypeUtils.Runtime;

/// <summary>Migration tests for the <see cref="NullableSerializer{T}"/>.</summary>
public class NullableSerializerUpgradeTest : TypeSerializerUpgradeTestBase
{
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestNullableSerializer(bool padded) =>
        AssertUpgrade(
            CreateSerializer(padded),
            null,
            CreateSerializer(padded),
            Compatibility.AsIs,
            expectedData: null,
            newData: 5L);

    private static TypeSerializer<long?> CreateSerializer(bool padded) =>
        NullableSerializer.Wrap(new ConvertingSerializer<long?, long>(LongSerializer.Instance), padded);
}
