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

public class IntMaximumTest
{
    [Fact]
    public void TestGet()
    {
        var max = new IntMaximum();
        Assert.Equal(int.MinValue, max.LocalValue);
    }

    [Fact]
    public void TestResetLocal()
    {
        var max = new IntMaximum();
        max.Add(13);
        Assert.Equal(13, max.LocalValue);

        max.ResetLocal();
        Assert.Equal(int.MinValue, max.LocalValue);
    }

    [Fact]
    public void TestAdd()
    {
        var max = new IntMaximum();

        max.Add(1234);
        max.Add(9876);
        max.Add(-987);
        max.Add(-123);

        Assert.Equal(9876, max.LocalValue);
    }

    [Fact]
    public void TestMerge()
    {
        var max1 = new IntMaximum();
        max1.Add(1234);

        var max2 = new IntMaximum();
        max2.Add(5678);

        max2.Merge(max1);
        Assert.Equal(5678, max2.LocalValue);

        max1.Merge(max2);
        Assert.Equal(5678, max1.LocalValue);
    }

    [Fact]
    public void TestClone()
    {
        var max = new IntMaximum();
        max.Add(42);

        IntMaximum clone = max.Clone();
        Assert.Equal(42, clone.LocalValue);
    }
}
