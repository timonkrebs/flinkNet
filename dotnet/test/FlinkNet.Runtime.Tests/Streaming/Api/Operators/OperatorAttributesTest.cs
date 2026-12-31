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

using FlinkNet.Streaming.Api.Operators;
using Xunit;

namespace FlinkNet.Tests.Streaming.Api.Operators;

/// <summary>Tests for <see cref="OperatorAttributes"/> and
/// <see cref="OperatorAttributesBuilder"/>.</summary>
public class OperatorAttributesTest
{
    [Fact]
    public void TestDefaultValues()
    {
        OperatorAttributes attributes = new OperatorAttributesBuilder().Build();
        Assert.False(attributes.IsOutputOnlyAfterEndOfStream);
        Assert.False(attributes.IsInternalSorterSupported);
    }

    [Fact]
    public void TestSetAndGet()
    {
        OperatorAttributes attributes =
            new OperatorAttributesBuilder().SetOutputOnlyAfterEndOfStream(true).Build();
        Assert.True(attributes.IsOutputOnlyAfterEndOfStream);
        Assert.False(attributes.IsInternalSorterSupported);
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestInternalSorter()
    {
        OperatorAttributes attributes =
            new OperatorAttributesBuilder().SetInternalSorterSupported(true).Build();

        Assert.True(attributes.IsInternalSorterSupported);
        Assert.False(attributes.IsOutputOnlyAfterEndOfStream);
    }
}
