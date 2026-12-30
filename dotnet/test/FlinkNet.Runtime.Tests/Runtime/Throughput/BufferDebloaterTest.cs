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

using FlinkNet.Configuration;
using FlinkNet.Runtime.Throughput;
using Xunit;

namespace FlinkNet.Tests.Runtime.Throughput;

/// <summary>Test for <see cref="BufferDebloater"/>.</summary>
public class BufferDebloaterTest
{
    [Theory]
    // testZeroBuffersInUse: if the gate returns the zero buffers in use it should be transformed to 1.
    [InlineData(1000, 50, 2400, 0, 1200, 1200)]
    // testCorrectBufferSizeCalculation
    [InlineData(1200, 50, 1100, 16, 3333, 250)]
    // testCalculatedBufferSizeLessThanMin
    [InlineData(1200, 250, 1100, 16, 3333, 250)]
    // testCalculatedBufferSizeForThroughputZero: the min buffer size will be taken.
    [InlineData(1200, 50, 1100, 16, 0, 50)]
    // testConfiguredConsumptionTimeIsTooLow: the min buffer size will be taken.
    [InlineData(7, 50, 1100, 16, 3333, 50)]
    // testCalculatedBufferSizeGreaterThanMax: the max value is taken. No updates should happen because the
    // old value is equal to the new value.
    [InlineData(1200, 50, 248, 16, 3333, null)]
    // testCalculatedBufferSlightlyDifferentFromCurrentOne: no updates should happen because the new value is
    // not so different from the old one.
    [InlineData(1200, 50, 250, 16, 3333, null)]
    public void TestBufferSizeCalculation(
        int debloatTarget,
        int minBufferSize,
        int maxBufferSize,
        int numberOfBuffersInUse,
        long throughput,
        int? expectedBufferSize) =>
        Assert.Equal(
            expectedBufferSize,
            CreateBufferDebloater(debloatTarget, minBufferSize, maxBufferSize)
                .RecalculateBufferSize(throughput, numberOfBuffersInUse));

    [Fact]
    public void TestAnnouncedMaxBufferSizeDespiteLastDiffLessThanThreshold()
    {
        BufferDebloater bufferDebloater = CreateBufferDebloater(1000, 50, 1100);
        Assert.Equal(500, bufferDebloater.RecalculateBufferSize(500, 1));

        // Calculate the buffer size a little lower than the max buffer size.
        bufferDebloater.RecalculateBufferSize(1000, 1);
        Assert.Equal(1000, bufferDebloater.LastBufferSize);

        // Recalculate the buffer size to max value. The max value should be announced despite it differ from
        // the previous one by less than threshold value.
        Assert.Equal(1100, bufferDebloater.RecalculateBufferSize(2000, 1));
        Assert.Equal(1100, bufferDebloater.LastBufferSize);

        // Make sure that there is no repeated announcement of max buffer size.
        Assert.Null(bufferDebloater.RecalculateBufferSize(2000, 1));
    }

    [Fact]
    public void TestAnnouncedMinBufferSizeEvenDespiteLastDiffLessThanThreshold()
    {
        BufferDebloater bufferDebloater = CreateBufferDebloater(1000, 50, 1100);
        Assert.Equal(60, bufferDebloater.RecalculateBufferSize(60, 1));

        // Calculate the buffer size a little greater than the min buffer size.
        bufferDebloater.RecalculateBufferSize(60, 1);
        Assert.Equal(60, bufferDebloater.LastBufferSize);

        // Recalculate the buffer size to min value. The min value should be announced despite it differ from
        // the previous one by less than threshold value.
        Assert.Equal(50, bufferDebloater.RecalculateBufferSize(40, 1));
        Assert.Equal(50, bufferDebloater.LastBufferSize);

        // Make sure that there is no repeated announcement of min buffer size.
        Assert.Null(bufferDebloater.RecalculateBufferSize(40, 1));
    }

    [Fact]
    public void TestSkipUpdate()
    {
        const int MaxBufferSize = 32768;
        const int MinBufferSize = 256;
        const double Threshold = 0.3;
        BufferDebloater bufferDebloater =
            CreateBufferDebloater(1000, MinBufferSize, MaxBufferSize, (int)(Threshold * 100));

        const int CurrentBufferSize = MaxBufferSize / 2;
        Assert.Equal(CurrentBufferSize, bufferDebloater.RecalculateBufferSize(CurrentBufferSize, 1));

        // It is true because less than threshold.
        const int Delta = (int)(CurrentBufferSize * Threshold);
        foreach (int newSize in new[]
                 {
                     CurrentBufferSize,
                     CurrentBufferSize - 1,
                     CurrentBufferSize + 1,
                     CurrentBufferSize - Delta + 1,
                     CurrentBufferSize + Delta - 1,
                 })
        {
            Assert.True(bufferDebloater.SkipUpdate(newSize));
        }

        // It is false because it reaches threshold. Beyond the min and max size is always false.
        foreach (int newSize in new[]
                 {
                     CurrentBufferSize - Delta,
                     CurrentBufferSize + Delta,
                     MinBufferSize + 1,
                     MinBufferSize,
                     MaxBufferSize - 1,
                     MaxBufferSize,
                     MaxBufferSize + 1,
                     MinBufferSize - 1,
                 })
        {
            Assert.False(bufferDebloater.SkipUpdate(newSize));
        }
    }

    /// <summary>Not in Java, where the last one overflows.</summary>
    [Theory]
    [InlineData(1000, 1000, 1, 1000)]
    [InlineData(500, 1000, 2, 4000)]
    [InlineData(3_000_000_000, 1_000_000_000, 3, 1000)]
    public void TestEstimatedTimeToConsumeBuffers(
        long throughput, int maxBufferSize, int buffersInUse, int expectedMilliseconds)
    {
        BufferDebloater bufferDebloater = CreateBufferDebloater(10_000, 50, maxBufferSize);
        bufferDebloater.RecalculateBufferSize(throughput, buffersInUse);
        Assert.Equal(
            TimeSpan.FromMilliseconds(expectedMilliseconds),
            bufferDebloater.LastEstimatedTimeToConsumeBuffers);
    }

    private static BufferDebloater CreateBufferDebloater(
        int debloatTarget, int minBufferSize, int maxBufferSize, int? thresholdPercentages = null) =>
        new(
            "Unknown task name in test",
            0,
            debloatTarget,
            maxBufferSize,
            minBufferSize,
            thresholdPercentages ?? TaskManagerOptions.BufferDebloatThresholdPercentages.DefaultValue,
            1);
}
