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

public class DoubleMinimumTest
{
    [Fact]
    public void TestGet()
    {
        var min = new DoubleMinimum();
        Assert.Equal(double.PositiveInfinity, min.LocalValue);
    }

    [Fact]
    public void TestResetLocal()
    {
        var min = new DoubleMinimum();
        min.Add(13.57902468);
        Assert.Equal(13.57902468, min.LocalValue);

        min.ResetLocal();
        Assert.Equal(double.PositiveInfinity, min.LocalValue);
    }

    [Fact]
    public void TestAdd()
    {
        var min = new DoubleMinimum();

        min.Add(1234.5768);
        min.Add(9876.5432);
        min.Add(-987.6543);
        min.Add(-123.4567);

        Assert.Equal(-987.6543, min.LocalValue);
    }

    [Fact]
    public void TestMerge()
    {
        var min1 = new DoubleMinimum();
        min1.Add(1234.5768);

        var min2 = new DoubleMinimum();
        min2.Add(5678.9012);

        min2.Merge(min1);
        Assert.Equal(1234.5768, min2.LocalValue);

        min1.Merge(min2);
        Assert.Equal(1234.5768, min1.LocalValue);
    }

    [Fact]
    public void TestClone()
    {
        var min = new DoubleMinimum();
        min.Add(3.14159265359);

        DoubleMinimum clone = min.Clone();
        Assert.Equal(3.14159265359, clone.LocalValue);
    }

    [Fact]
    public void TestSpecialValues()
    {
        Assert.Equal("DoubleMinimum -0.0", Add(0.0, -0.0).ToString());
        Assert.Equal("DoubleMinimum -0.0", Add(-0.0, 0.0).ToString());
        Assert.Equal("DoubleMinimum NaN", Add(1, double.NaN).ToString());
        Assert.Equal("DoubleMinimum NaN", Add(double.NaN, 1).ToString());

        static DoubleMinimum Add(double first, double second)
        {
            var min = new DoubleMinimum(first);
            min.Add(second);
            return min;
        }
    }
}
