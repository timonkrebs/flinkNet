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

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>Test for <see cref="BufferDebloatConfiguration"/>.</summary>
public class BufferDebloatConfigurationTest
{
    [Fact]
    public void TestMinGreaterThanMaxBufferSize()
    {
        var config = new Configuration();
        config.Set(TaskManagerOptions.MinMemorySegmentSize, new MemorySize(50));
        config.Set(TaskManagerOptions.MemorySegmentSize, new MemorySize(49));

        Assert.ThrowsAny<ArgumentException>(() => BufferDebloatConfiguration.FromConfiguration(config));
    }

    [Fact]
    public void TestNegativeConsumptionTime()
    {
        var config = new Configuration();
        config.Set(TaskManagerOptions.BufferDebloatTarget, TimeSpan.FromMilliseconds(-1));

        Assert.ThrowsAny<ArgumentException>(() => BufferDebloatConfiguration.FromConfiguration(config));
    }

    /// <summary>Not in Java.</summary>
    [Theory]
    [InlineData(100, 1000, 50, 10)] // starts below the minimum
    [InlineData(100, 1000, 1001, 10)] // starts above the maximum
    [InlineData(100, 1000, 500, 0)] // no samples
    [InlineData(0, 1000, 500, 10)]
    [InlineData(0, 0, 0, 10)]
    public void TestInvalidNumbers(int minSize, int maxSize, int startingSize, int numberOfSamples)
    {
        var config = new Configuration();
        config.Set(TaskManagerOptions.MinMemorySegmentSize, new MemorySize(minSize));
        config.Set(TaskManagerOptions.MemorySegmentSize, new MemorySize(maxSize));
        config.Set(TaskManagerOptions.StartingMemorySegmentSize, new MemorySize(startingSize));
        config.Set(TaskManagerOptions.BufferDebloatSamples, numberOfSamples);

        Assert.ThrowsAny<ArgumentException>(() => BufferDebloatConfiguration.FromConfiguration(config));
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestDefaults()
    {
        BufferDebloatConfiguration debloatConfiguration =
            BufferDebloatConfiguration.FromConfiguration(new Configuration());
        Assert.False(debloatConfiguration.IsEnabled);
        Assert.Equal(TimeSpan.FromSeconds(1), debloatConfiguration.TargetTotalTime);
        Assert.Equal(1024, debloatConfiguration.StartingBufferSize);
        Assert.Equal(32 * 1024, debloatConfiguration.MaxBufferSize);
        Assert.Equal(256, debloatConfiguration.MinBufferSize);
        Assert.Equal(25, debloatConfiguration.BufferDebloatThresholdPercentages);
        Assert.Equal(20, debloatConfiguration.NumberOfSamples);
    }
}
