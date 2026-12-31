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

using FlinkNet.Metrics;
using FlinkNet.Runtime.Metrics;
using Xunit;

namespace FlinkNet.Tests.Runtime.Metrics;

/// <summary>Tests for the <see cref="DescriptiveStatisticsHistogram"/>. Java also tests that the statistics
/// can be copied and serialized.</summary>
public class DescriptiveStatisticsHistogramTest
{
    [Fact]
    public void TestDescriptiveHistogram()
    {
        const int Size = 10;
        var histogram = new DescriptiveStatisticsHistogram(Size);

        for (int i = 0; i < 2 * Size; i++)
        {
            histogram.Update(i);

            HistogramStatistics statistics = histogram.GetStatistics();
            Assert.Equal(i + 1, histogram.Count);
            Assert.Equal(Math.Min(i + 1, Size), statistics.Size);
            Assert.Equal(i, statistics.Max);
            Assert.Equal(Math.Max(0, i + 1 - Size), statistics.Min);
            if (i == Size - 1)
            {
                Assert.Equal((Size - 1) / 2.0, statistics.GetQuantile(0.5), 0.001);
            }
        }

        Assert.Equal(Size + ((Size - 1) / 2.0), histogram.GetStatistics().GetQuantile(0.5), 0.001);
    }

    [Fact]
    public void TestOperations()
    {
        var statistics = new DescriptiveStatisticsHistogramStatistics([3, 2, 1, 4, 5, 6, 7, 8, 9]);
        Assert.Equal(1, statistics.GetQuantile(0.005));
        Assert.Equal(9, statistics.GetQuantile(1));
        Assert.Equal(2.5, statistics.GetQuantile(0.25));
        Assert.Equal(8.1, statistics.GetQuantile(0.81), 1e-12);
        Assert.Equal(9, statistics.Size);
        Assert.Equal(1, statistics.Min);
        Assert.Equal(9, statistics.Max);
        Assert.Equal(5, statistics.Mean);
        Assert.Equal(Math.Sqrt(7.5), statistics.StdDev, 1e-12);
        Assert.Equal(new long[] { 3, 2, 1, 4, 5, 6, 7, 8, 9 }, statistics.Values);
    }

    /// <summary>Not in Java: histograms without or with few values.</summary>
    [Fact]
    public void TestCornerCases()
    {
        HistogramStatistics empty = new DescriptiveStatisticsHistogram(5).GetStatistics();
        Assert.Equal(0, empty.Size);
        Assert.Empty(empty.Values);
        Assert.Equal((0, 0), (empty.Min, empty.Max));
        Assert.Equal((double.NaN, double.NaN), (empty.Mean, empty.StdDev));
        Assert.Equal(double.NaN, empty.GetQuantile(0.5));

        var histogram = new DescriptiveStatisticsHistogram(5);
        histogram.Update(long.MaxValue);
        HistogramStatistics single = histogram.GetStatistics();
        Assert.Equal((long.MaxValue, long.MaxValue), (single.Min, single.Max));
        Assert.Equal(new long[] { long.MaxValue }, single.Values);
        Assert.Equal(0, single.StdDev);
        Assert.Equal(long.MaxValue, single.GetQuantile(0.5));

        histogram.Update(-5);
        Assert.Equal((-5, long.MaxValue), (histogram.GetStatistics().Min, histogram.GetStatistics().Max));
        Assert.Equal(1, single.Size);

        Assert.Throws<ArgumentOutOfRangeException>(() => single.GetQuantile(0));
        Assert.Throws<ArgumentOutOfRangeException>(() => empty.GetQuantile(1.01));
        Assert.Throws<ArgumentOutOfRangeException>(() => empty.GetQuantile(double.NaN));
    }
}
