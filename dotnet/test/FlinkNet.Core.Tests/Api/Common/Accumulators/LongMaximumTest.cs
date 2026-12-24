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

using FlinkNet.Api.Common.Accumulators;
using Xunit;

namespace FlinkNet.Tests.Api.Common.Accumulators;

public class LongMaximumTest
{
    [Fact]
    public void TestGet()
    {
        var max = new LongMaximum();
        Assert.Equal(long.MinValue, max.LocalValue);
    }

    [Fact]
    public void TestResetLocal()
    {
        var max = new LongMaximum();
        max.Add(9876543210L);
        Assert.Equal(9876543210L, max.LocalValue);

        max.ResetLocal();
        Assert.Equal(long.MinValue, max.LocalValue);
    }

    [Fact]
    public void TestAdd()
    {
        var max = new LongMaximum();

        max.Add(1234567890);
        max.Add(9876543210L);
        max.Add(-9876543210L);
        max.Add(-1234567890);

        Assert.Equal(9876543210L, max.LocalValue);
    }

    [Fact]
    public void TestMerge()
    {
        var max1 = new LongMaximum();
        max1.Add(1234567890987654321L);

        var max2 = new LongMaximum();
        max2.Add(5678909876543210123L);

        max2.Merge(max1);
        Assert.Equal(5678909876543210123L, max2.LocalValue);

        max1.Merge(max2);
        Assert.Equal(5678909876543210123L, max1.LocalValue);
    }

    [Fact]
    public void TestClone()
    {
        var max = new LongMaximum();
        max.Add(4242424242424242L);

        LongMaximum clone = max.Clone();
        Assert.Equal(4242424242424242L, clone.LocalValue);
    }
}
