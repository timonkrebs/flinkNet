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

using FlinkNet.Api.Common.Resources;
using Xunit;

namespace FlinkNet.Tests.Api.Common.Resources;

public class CpuResourceTest
{
    [Theory]
    [InlineData(0, "0.00 cores")]
    [InlineData(1, "1.00 cores")]
    [InlineData(1.2, "1.20 cores")]
    [InlineData(1.23, "1.23 cores")]
    [InlineData(1.234, "1.23 cores")]
    [InlineData(1.235, "1.24 cores")]
    [InlineData(1.225, "1.23 cores")]
    [InlineData(10, "10.00 cores")]
    [InlineData(100, "100.00 cores")]
    [InlineData(1000, "1000.00 cores")]
    [InlineData(123456789, "123456789.00 cores")]
    [InlineData(12345.6789, "12345.68 cores")]
    public void TestToHumanReadableString(double value, string expected) =>
        Assert.Equal(expected, new CpuResource(value).ToHumanReadableString());

    [Fact]
    public void TestName()
    {
        CpuResource cores = new CpuResource(3).Multiply(2);

        Assert.Equal("CPU", cores.Name);
        Assert.Equal("Resource(CPU: 6)", cores.ToString());
    }
}
