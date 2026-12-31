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
using FlinkNet.Runtime.TaskManager;
using Xunit;

namespace FlinkNet.Tests.Runtime.TaskExecutor;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>Unit test for <see cref="NettyShuffleEnvironmentConfiguration"/>.</summary>
public class NettyShuffleEnvironmentConfigurationTest
{
    private static readonly MemorySize MemSizeParam = new(128L * 1024 * 1024);

    [Fact]
    public void TestNetworkBufferNumberCalculation()
    {
        var config = new Configuration();
        config.Set(TaskManagerOptions.MemorySegmentSize, MemorySize.Parse("1m"));
        int numNetworkBuffers =
            NettyShuffleEnvironmentConfiguration.FromConfiguration(config, MemSizeParam).NumNetworkBuffers;
        Assert.Equal(128, numNetworkBuffers);
    }

    /// <summary>
    /// Verifies that <see cref="NettyShuffleEnvironmentConfiguration.FromConfiguration"/> returns the
    /// correct result for new configurations via
    /// <see cref="NettyShuffleEnvironmentOptions.NetworkRequestBackoffInitial"/>,
    /// <see cref="NettyShuffleEnvironmentOptions.NetworkRequestBackoffMax"/>.
    /// </summary>
    [Fact]
    public void TestNetworkRequestBackoffAndBuffers()
    {
        // set some non-default values
        var config = new Configuration();
        config.Set(NettyShuffleEnvironmentOptions.NetworkRequestBackoffInitial, 100);
        config.Set(NettyShuffleEnvironmentOptions.NetworkRequestBackoffMax, 200);

        NettyShuffleEnvironmentConfiguration networkConfig =
            NettyShuffleEnvironmentConfiguration.FromConfiguration(config, MemSizeParam);

        Assert.Equal(100, networkConfig.PartitionRequestInitialBackoff);
        Assert.Equal(200, networkConfig.PartitionRequestMaxBackoff);
    }

    /// <summary>Not in Java: all values that aren't configured.</summary>
    [Fact]
    public void TestDefaults()
    {
        NettyShuffleEnvironmentConfiguration config =
            NettyShuffleEnvironmentConfiguration.FromConfiguration(new Configuration(), MemSizeParam);
        Assert.False(config.DebloatConfiguration.IsEnabled);
        Assert.Equal(
            new NettyShuffleEnvironmentConfiguration
            {
                NumNetworkBuffers = 4096,
                NetworkBufferSize = 32 * 1024,
                StartingBufferSize = int.MaxValue,
                PartitionRequestInitialBackoff = 100,
                PartitionRequestMaxBackoff = 10_000,
                NetworkBuffersPerChannel = 2,
                FloatingNetworkBuffersPerGate = 8,
                MaxRequiredBuffersPerGate = null,
                RequestSegmentsTimeout = TimeSpan.FromSeconds(30),
                IsNetworkDetailedMetrics = false,
                MaxBuffersPerChannel = 10,
                MaxOverdraftBuffersPerGate = 20,
                DebloatConfiguration = config.DebloatConfiguration,
            },
            config);
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestConfiguredValues()
    {
        var config = new Configuration();
        config.SetString("taskmanager.network.detailed-metrics", "true");
        config.SetString("taskmanager.network.memory.read-buffer.required-per-gate.max", "1");
        config.SetString("taskmanager.net.request-backoff.initial", "3");
        config.SetString("taskmanager.net.request-backoff.max", "4");
        config.SetString("taskmanager.network.memory.buffers-request-timeout", "5 s");
        config.SetString("taskmanager.memory.starting-segment-size", "2 kb");
        config.SetString("taskmanager.network.memory.buffer-debloat.enabled", "true");

        NettyShuffleEnvironmentConfiguration networkConfig =
            NettyShuffleEnvironmentConfiguration.FromConfiguration(config, MemSizeParam);

        Assert.True(networkConfig.IsNetworkDetailedMetrics);
        Assert.Equal(1, networkConfig.MaxRequiredBuffersPerGate);
        Assert.Equal(3, networkConfig.PartitionRequestInitialBackoff);
        Assert.Equal(4, networkConfig.PartitionRequestMaxBackoff);
        Assert.Equal(TimeSpan.FromSeconds(5), networkConfig.RequestSegmentsTimeout);
        Assert.Equal(2048, networkConfig.StartingBufferSize);
        Assert.True(networkConfig.DebloatConfiguration.IsEnabled);

        // buffers only start with a smaller size if it is adapted later
        config.Set(TaskManagerOptions.BufferDebloatEnabled, false);
        Assert.Equal(
            int.MaxValue,
            NettyShuffleEnvironmentConfiguration.FromConfiguration(config, MemSizeParam).StartingBufferSize);
    }

    /// <summary>Not in Java: memory that isn't enough for another buffer is tolerated.</summary>
    [Fact]
    public void TestRemainingMemory() =>
        Assert.Equal(
            1,
            NettyShuffleEnvironmentConfiguration.FromConfiguration(
                new Configuration(), new MemorySize(64 * 1024 - 1)).NumNetworkBuffers);

    /// <summary>Not in Java.</summary>
    [Theory]
    [InlineData("2 kb", "2048 - Minimum memory segment size is 4096")]
    [InlineData("5000 bytes", "5000 - Memory segment size must be a power of 2.")]
    public void TestInvalidSegmentSize(string segmentSize, string expectedMessage)
    {
        var config = new Configuration();
        config.Set(TaskManagerOptions.MemorySegmentSize, MemorySize.Parse(segmentSize));

        IllegalConfigurationException exception = Assert.Throws<IllegalConfigurationException>(
            () => NettyShuffleEnvironmentConfiguration.FromConfiguration(config, MemSizeParam));

        Assert.Equal(
            $"Invalid configuration value for taskmanager.memory.segment-size : {expectedMessage}",
            exception.Message);
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestNoBuffersForGate()
    {
        var config = new Configuration();
        config.Set(NettyShuffleEnvironmentOptions.NetworkReadMaxRequiredBuffersPerGate, 0);

        ArgumentException exception = Assert.Throws<ArgumentException>(
            () => NettyShuffleEnvironmentConfiguration.FromConfiguration(config, MemSizeParam));

        Assert.Equal(
            "At least one buffer is required for each gate, please increase the value of "
                + "taskmanager.network.memory.read-buffer.required-per-gate.max.",
            exception.Message);
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestTooMuchMemory()
    {
        var config = new Configuration();
        config.Set(TaskManagerOptions.MemorySegmentSize, new MemorySize(4096));
        long maxMemory = 4096L * int.MaxValue;

        Assert.Equal(
            int.MaxValue,
            NettyShuffleEnvironmentConfiguration.FromConfiguration(config, new MemorySize(maxMemory + 4095))
                .NumNetworkBuffers);
        ArgumentException exception = Assert.Throws<ArgumentException>(
            () => NettyShuffleEnvironmentConfiguration.FromConfiguration(
                config, new MemorySize(maxMemory + 4096)));
        Assert.Equal(
            "The given number of memory bytes (8796093022208) corresponds to more than 2147483647 pages.",
            exception.Message);
    }
}
