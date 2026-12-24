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

public class IntMinimumTest
{
    [Fact]
    public void TestGet()
    {
        var min = new IntMinimum();
        Assert.Equal(int.MaxValue, min.LocalValue);
    }

    [Fact]
    public void TestResetLocal()
    {
        var min = new IntMinimum();
        min.Add(13);
        Assert.Equal(13, min.LocalValue);

        min.ResetLocal();
        Assert.Equal(int.MaxValue, min.LocalValue);
    }

    [Fact]
    public void TestAdd()
    {
        var min = new IntMinimum();

        min.Add(1234);
        min.Add(9876);
        min.Add(-987);
        min.Add(-123);

        Assert.Equal(-987, min.LocalValue);
    }

    [Fact]
    public void TestMerge()
    {
        var min1 = new IntMinimum();
        min1.Add(1234);

        var min2 = new IntMinimum();
        min2.Add(5678);

        min2.Merge(min1);
        Assert.Equal(1234, min2.LocalValue);

        min1.Merge(min2);
        Assert.Equal(1234, min1.LocalValue);
    }

    [Fact]
    public void TestClone()
    {
        var min = new IntMinimum();
        min.Add(42);

        IntMinimum clone = min.Clone();
        Assert.Equal(42, clone.LocalValue);
    }
}
