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

public class LongMinimumTest
{
    [Fact]
    public void TestGet()
    {
        var min = new LongMinimum();
        Assert.Equal(long.MaxValue, min.LocalValue);
    }

    [Fact]
    public void TestResetLocal()
    {
        var min = new LongMinimum();
        min.Add(9876543210L);
        Assert.Equal(9876543210L, min.LocalValue);

        min.ResetLocal();
        Assert.Equal(long.MaxValue, min.LocalValue);
    }

    [Fact]
    public void TestAdd()
    {
        var min = new LongMinimum();

        min.Add(1234567890);
        min.Add(9876543210L);
        min.Add(-9876543210L);
        min.Add(-1234567890);

        Assert.Equal(-9876543210L, min.LocalValue);
    }

    [Fact]
    public void TestMerge()
    {
        var min1 = new LongMinimum();
        min1.Add(1234567890987654321L);

        var min2 = new LongMinimum();
        min2.Add(5678909876543210123L);

        min2.Merge(min1);
        Assert.Equal(1234567890987654321L, min2.LocalValue);

        min1.Merge(min2);
        Assert.Equal(1234567890987654321L, min1.LocalValue);
    }

    [Fact]
    public void TestClone()
    {
        var min = new LongMinimum();
        min.Add(4242424242424242L);

        LongMinimum clone = min.Clone();
        Assert.Equal(4242424242424242L, clone.LocalValue);
    }
}
