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

public class AverageAccumulatorTest
{
    [Fact]
    public void TestGet()
    {
        var average = new AverageAccumulator();
        Assert.Equal(0.0, average.LocalValue);
        Assert.Equal("AverageAccumulator 0.0 for 0 elements", average.ToString());
    }

    [Fact]
    public void TestAdd()
    {
        var average = new AverageAccumulator();
        for (int i = 0; i < 10; i++)
        {
            average.Add(i);
        }
        Assert.Equal(4.5, average.LocalValue);
        Assert.Equal("AverageAccumulator 4.5 for 10 elements", average.ToString());
        average.ResetLocal();

        for (long i = 0; i < 10; i++)
        {
            average.Add(i);
        }
        Assert.Equal(4.5, average.LocalValue);
        average.ResetLocal();

        for (double i = 0; i < 10; i++)
        {
            average.Add(i);
        }
        Assert.Equal(4.5, average.LocalValue);
        average.ResetLocal();

        Assert.Equal(0.0, average.LocalValue);
    }

    [Fact]
    public void TestMergeSuccess()
    {
        var avg1 = new AverageAccumulator();
        for (int i = 0; i < 5; i++)
        {
            avg1.Add(i);
        }

        var avg2 = new AverageAccumulator();
        for (int i = 5; i < 10; i++)
        {
            avg2.Add(i);
        }

        avg1.Merge(avg2);
        Assert.Equal(4.5, avg1.LocalValue);
    }

    [Fact]
    public void TestMergeFailed()
    {
        var average = new AverageAccumulator();
        average.Add(1);

        foreach (IAccumulator<double, double> other in new[] { null!, new DoubleCounter(1) })
        {
            var e = Assert.Throws<ArgumentException>(() => average.Merge(other));
            Assert.Equal("The merged accumulator must be AverageAccumulator.", e.Message);
        }
    }

    [Fact]
    public void TestClone()
    {
        var average = new AverageAccumulator();
        average.Add(1);

        AverageAccumulator averageNew = average.Clone();
        average.Add(3);

        Assert.Equal(1, averageNew.LocalValue);
        Assert.Equal(2, average.LocalValue);
    }
}
