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

using FlinkNet.Runtime.Throughput;
using Xunit;

namespace FlinkNet.Tests.Runtime.Throughput;

/// <summary>Test for <see cref="BufferSizeEMA"/>.</summary>
public class BufferSizeEMATest
{
    [Fact]
    public void TestCalculationBufferSize()
    {
        var calculator = new BufferSizeEMA(200, 10, 3);

        // The result value seeks to the bottom limit but it will take a while until it reaches it.
        Assert.Equal(104, calculator.CalculateBufferSize(111, 13));
        Assert.Equal(60, calculator.CalculateBufferSize(107, 7));
        Assert.Equal(38, calculator.CalculateBufferSize(107, 7));
        Assert.Equal(26, calculator.CalculateBufferSize(107, 7));
        Assert.Equal(21, calculator.CalculateBufferSize(107, 7));
        Assert.Equal(18, calculator.CalculateBufferSize(107, 7));
        Assert.Equal(13, calculator.CalculateBufferSize(107, 13));
        Assert.Equal(11, calculator.CalculateBufferSize(107, 13));
        Assert.Equal(10, calculator.CalculateBufferSize(107, 13));

        // Upgrade
        Assert.Equal(15, calculator.CalculateBufferSize(333, 1));
        Assert.Equal(23, calculator.CalculateBufferSize(333, 1));
        Assert.Equal(34, calculator.CalculateBufferSize(333, 1));
        Assert.Equal(51, calculator.CalculateBufferSize(333, 1));
        Assert.Equal(76, calculator.CalculateBufferSize(333, 1));
        Assert.Equal(114, calculator.CalculateBufferSize(333, 1));
    }

    [Fact]
    public void TestSmallBufferSizeChanges()
    {
        const int NumberOfSamples = 10000;
        const int StartingBufferSize = 16;
        var calculator = new BufferSizeEMA(StartingBufferSize, 32 * 1024, 16, NumberOfSamples);
        for (int i = 0; i < NumberOfSamples; i++)
        {
            calculator.CalculateBufferSize(20000, 10);
        }
        Assert.True(calculator.CalculateBufferSize(10000, 10) > StartingBufferSize);
    }

    [Fact]
    public void TestSizeGreaterThanMaxSize()
    {
        var calculator = new BufferSizeEMA(200, 10, 3);

        // Decrease value to less than max.
        Assert.Equal(100, calculator.CalculateBufferSize(0, 1));

        // Impossible to exceed maximum.
        Assert.Equal(150, calculator.CalculateBufferSize(1000, 1));
        Assert.Equal(200, calculator.CalculateBufferSize(1000, 1));
        Assert.Equal(200, calculator.CalculateBufferSize(1000, 1));
    }

    [Fact]
    public void TestSizeLessThanMinSize()
    {
        var calculator = new BufferSizeEMA(200, 10, 3);

        // Impossible to less than min.
        Assert.Equal(100, calculator.CalculateBufferSize(0, 1));
        Assert.Equal(50, calculator.CalculateBufferSize(0, 1));
        Assert.Equal(25, calculator.CalculateBufferSize(0, 1));
        Assert.Equal(13, calculator.CalculateBufferSize(0, 1));
        Assert.Equal(10, calculator.CalculateBufferSize(0, 1));
        Assert.Equal(10, calculator.CalculateBufferSize(0, 1));
    }

    [Fact]
    public void TestNegativeTotalSize() =>
        Assert.ThrowsAny<ArgumentException>(() => new BufferSizeEMA(100, 200, 2).CalculateBufferSize(-1, 1));

    [Fact]
    public void TestZeroBuffers() =>
        Assert.ThrowsAny<ArgumentException>(() => new BufferSizeEMA(100, 200, 2).CalculateBufferSize(1, 0));
}
