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

using System.Globalization;
using FlinkNet.Api.Common.Accumulators;
using Xunit;

namespace FlinkNet.Tests.Api.Common.Accumulators;

/// <summary>Tests for <see cref="IntCounter"/>, <see cref="LongCounter"/> and
/// <see cref="DoubleCounter"/>.</summary>
public class CounterTest
{
    [Fact]
    public void TestIntCounter() =>
        TestCounter(
            new IntCounter(), 5, 7, 12, new IntCounter(int.MaxValue), int.MinValue + 4, "IntCounter 12");

    [Fact]
    public void TestLongCounter() =>
        TestCounter(
            new LongCounter(), 5, 7, 12, new LongCounter(long.MaxValue), long.MinValue + 4, "LongCounter 12");

    [Fact]
    public void TestDoubleCounter() =>
        TestCounter(new DoubleCounter(), 0.1, 0.2, 0.1 + 0.2, new DoubleCounter(1e9), 1e9 + 0.1,
            "DoubleCounter 0.30000000000000004");

    private static void TestCounter<T>(
        IAccumulator<T, T> counter, T first, T second, T sum, IAccumulator<T, T> started, T startedSum,
        string printed)
    {
        Assert.Equal(default, counter.LocalValue);

        counter.Add(first);
        IAccumulator<T, T> clone = counter.Clone();
        Assert.IsType(counter.GetType(), clone);
        Assert.Equal(first, clone.LocalValue);

        counter.Add(second);
        Assert.Equal(sum, counter.LocalValue);
        Assert.Equal(printed, counter.ToString());
        Assert.Equal(first, clone.LocalValue);

        started.Merge(clone);
        Assert.Equal(startedSum, started.LocalValue);
        Assert.Equal(first, clone.LocalValue);

        counter.ResetLocal();
        Assert.Equal(default, counter.LocalValue);
    }

    /// <summary>.NET formats a negative number with the sign of the current culture.</summary>
    [Fact]
    public void TestToStringDoesNotDependOnTheCulture()
    {
        CultureInfo culture = CultureInfo.CurrentCulture;
        var other = (CultureInfo)CultureInfo.InvariantCulture.Clone();
        other.NumberFormat.NegativeSign = "minus ";
        other.NumberFormat.NumberDecimalSeparator = ",";
        CultureInfo.CurrentCulture = other;
        try
        {
            Assert.Equal("IntCounter -1", new IntCounter(-1).ToString());
            Assert.Equal("LongCounter -1", new LongCounter(-1).ToString());
            Assert.Equal("DoubleCounter -1.5", new DoubleCounter(-1.5).ToString());
            Assert.Equal("IntMaximum -2147483648", new IntMaximum().ToString());
            Assert.Equal("IntMinimum -1", new IntMinimum(-1).ToString());
            Assert.Equal("LongMaximum -9223372036854775808", new LongMaximum().ToString());
            Assert.Equal("LongMinimum -1", new LongMinimum(-1).ToString());
            Assert.Equal("DoubleMaximum -Infinity", new DoubleMaximum().ToString());
            Assert.Equal("DoubleMinimum -1.0E22", new DoubleMinimum(-1e22).ToString());
        }
        finally
        {
            CultureInfo.CurrentCulture = culture;
        }
    }
}
