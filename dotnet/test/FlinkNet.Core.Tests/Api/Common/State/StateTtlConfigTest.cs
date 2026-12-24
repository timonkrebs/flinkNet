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

using FlinkNet.Api.Common.State;
using Xunit;
using static FlinkNet.Api.Common.State.StateTtlConfig;

namespace FlinkNet.Tests.Api.Common.State;

public class StateTtlConfigTest
{
    [Fact]
    public void TestStateTtlConfigBuildWithoutCleanupInBackground()
    {
        StateTtlConfig ttlConfig =
            NewBuilder(TimeSpan.FromSeconds(1)).DisableCleanupInBackground().Build();

        CleanupStrategies cleanupStrategies = ttlConfig.GetCleanupStrategies();
        Assert.False(cleanupStrategies.IsCleanupInBackground);
        Assert.Null(cleanupStrategies.IncrementalCleanupStrategy);
        Assert.Null(cleanupStrategies.RocksdbCompactFilterCleanupStrategy);
        Assert.False(cleanupStrategies.InRocksdbCompactFilter);
    }

    [Fact]
    public void TestStateTtlConfigBuildWithCleanupInBackground()
    {
        StateTtlConfig ttlConfig = NewBuilder(TimeSpan.FromSeconds(1)).Build();

        CleanupStrategies cleanupStrategies = ttlConfig.GetCleanupStrategies();
        Assert.True(cleanupStrategies.IsCleanupInBackground);
        Assert.NotNull(cleanupStrategies.IncrementalCleanupStrategy);
        Assert.Null(cleanupStrategies.RocksdbCompactFilterCleanupStrategy);
        Assert.True(cleanupStrategies.InRocksdbCompactFilter);
        Assert.Equal(5, cleanupStrategies.IncrementalCleanupStrategy.CleanupSize);
        Assert.False(cleanupStrategies.IncrementalCleanupStrategy.RunCleanupForEveryRecord);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-2)]
    public void TestStateTtlConfigBuildWithNonPositiveCleanupIncrementalSize(int illegalCleanUpSize)
    {
        Builder builder = NewBuilder(TimeSpan.FromSeconds(1));

        var e = Assert.Throws<ArgumentException>(
            () => builder.CleanupIncrementally(illegalCleanUpSize, false));
        Assert.Equal("Number of incrementally cleaned up state entries should be positive.", e.Message);
    }

    [Fact]
    public void TestDefaults()
    {
        StateTtlConfig config = NewBuilder(TimeSpan.FromMinutes(5)).Build();

        Assert.True(config.IsEnabled);
        Assert.Equal(TimeSpan.FromMinutes(5), config.TimeToLive);
        Assert.Equal(UpdateType.OnCreateAndWrite, config.GetUpdateType());
        Assert.Equal(StateVisibility.NeverReturnExpired, config.GetStateVisibility());
        Assert.Equal(TtlTimeCharacteristic.ProcessingTime, config.GetTtlTimeCharacteristic());
        Assert.False(config.GetCleanupStrategies().InFullSnapshot);
        Assert.Equal(
            "StateTtlConfig{updateType=OnCreateAndWrite, stateVisibility=NeverReturnExpired,"
                + " ttlTimeCharacteristic=ProcessingTime, ttl=00:05:00}",
            config.ToString());
    }

    [Fact]
    public void TestDisabled()
    {
        Assert.False(Disabled.IsEnabled);
        Assert.Equal(UpdateType.Disabled, Disabled.GetUpdateType());
        Assert.Equal(TimeSpan.MaxValue, Disabled.TimeToLive);
    }

    [Fact]
    public void TestUpdateTypeAndVisibility()
    {
        Builder builder = NewBuilder(TimeSpan.FromSeconds(1))
            .UpdateTtlOnReadAndWrite()
            .ReturnExpiredIfNotCleanedUp()
            .UseProcessingTime();

        StateTtlConfig config = builder.Build();
        Assert.Equal(UpdateType.OnReadAndWrite, config.GetUpdateType());
        Assert.Equal(StateVisibility.ReturnExpiredIfNotCleanedUp, config.GetStateVisibility());
        Assert.Equal(TtlTimeCharacteristic.ProcessingTime, config.GetTtlTimeCharacteristic());

        config = builder.UpdateTtlOnCreateAndWrite().NeverReturnExpired().Build();
        Assert.Equal(UpdateType.OnCreateAndWrite, config.GetUpdateType());
        Assert.Equal(StateVisibility.NeverReturnExpired, config.GetStateVisibility());
    }

    /// <summary>These are not affected if the default cleanup is disabled.</summary>
    [Fact]
    public void TestConfiguredCleanupStrategies()
    {
        CleanupStrategies cleanupStrategies = NewBuilder(TimeSpan.FromSeconds(1))
            .CleanupFullSnapshot()
            .CleanupIncrementally(10, true)
            .CleanupInRocksdbCompactFilter(100, TimeSpan.FromHours(2))
            .DisableCleanupInBackground()
            .Build()
            .GetCleanupStrategies();

        Assert.False(cleanupStrategies.IsCleanupInBackground);
        Assert.True(cleanupStrategies.InFullSnapshot);
        Assert.NotNull(cleanupStrategies.IncrementalCleanupStrategy);
        Assert.Equal(10, cleanupStrategies.IncrementalCleanupStrategy.CleanupSize);
        Assert.True(cleanupStrategies.IncrementalCleanupStrategy.RunCleanupForEveryRecord);
        Assert.True(cleanupStrategies.InRocksdbCompactFilter);
        Assert.NotNull(cleanupStrategies.RocksdbCompactFilterCleanupStrategy);
        Assert.Equal(100, cleanupStrategies.RocksdbCompactFilterCleanupStrategy.QueryTimeAfterNumEntries);
        Assert.Equal(
            TimeSpan.FromHours(2),
            cleanupStrategies.RocksdbCompactFilterCleanupStrategy.PeriodicCompactionTime);
    }

    [Fact]
    public void TestDefaultPeriodicCompactionTime()
    {
        RocksdbCompactFilterCleanupStrategy? strategy = NewBuilder(TimeSpan.FromSeconds(1))
            .CleanupInRocksdbCompactFilter(1000)
            .Build()
            .GetCleanupStrategies()
            .RocksdbCompactFilterCleanupStrategy;

        Assert.NotNull(strategy);
        Assert.Equal(1000, strategy.QueryTimeAfterNumEntries);
        Assert.Equal(TimeSpan.FromDays(30), strategy.PeriodicCompactionTime);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-TimeSpan.TicksPerSecond)]
    [InlineData(TimeSpan.TicksPerMillisecond - 1)]
    public void TestNonPositiveTimeToLive(long ticks)
    {
        var e = Assert.Throws<ArgumentException>(() => NewBuilder(TimeSpan.FromTicks(ticks)).Build());
        Assert.Equal("TTL is expected to be positive.", e.Message);
    }

    [Fact]
    public void TestShortestTimeToLive()
    {
        var ttl = TimeSpan.FromMilliseconds(1);
        Assert.Equal(ttl, NewBuilder(ttl).Build().TimeToLive);
    }

    [Fact]
    public void TestBuilderFromConfig()
    {
        StateTtlConfig original = NewBuilder(TimeSpan.FromSeconds(1))
            .UpdateTtlOnReadAndWrite()
            .ReturnExpiredIfNotCleanedUp()
            .CleanupFullSnapshot()
            .CleanupIncrementally(10, true)
            .CleanupInRocksdbCompactFilter(100)
            .DisableCleanupInBackground()
            .Build();

        StateTtlConfig copy = NewBuilder(original).SetTimeToLive(TimeSpan.FromSeconds(2)).Build();

        Assert.Equal(TimeSpan.FromSeconds(1), NewBuilder(original).Build().TimeToLive);
        Assert.Equal(TimeSpan.FromSeconds(2), copy.TimeToLive);
        Assert.Equal(original.GetUpdateType(), copy.GetUpdateType());
        Assert.Equal(original.GetStateVisibility(), copy.GetStateVisibility());
        Assert.Equal(original.GetTtlTimeCharacteristic(), copy.GetTtlTimeCharacteristic());

        CleanupStrategies strategies = original.GetCleanupStrategies();
        CleanupStrategies copiedStrategies = copy.GetCleanupStrategies();
        Assert.False(copiedStrategies.IsCleanupInBackground);
        Assert.True(copiedStrategies.InFullSnapshot);
        Assert.Same(strategies.IncrementalCleanupStrategy, copiedStrategies.IncrementalCleanupStrategy);
        Assert.Same(
            strategies.RocksdbCompactFilterCleanupStrategy,
            copiedStrategies.RocksdbCompactFilterCleanupStrategy);
    }

    /// <summary>A copy does not take the default strategy for a configured one.</summary>
    [Fact]
    public void TestBuilderFromConfigWithDefaultCleanup()
    {
        StateTtlConfig original = NewBuilder(TimeSpan.FromSeconds(1)).Build();

        CleanupStrategies cleanupStrategies =
            NewBuilder(original).DisableCleanupInBackground().Build().GetCleanupStrategies();

        Assert.NotNull(original.GetCleanupStrategies().IncrementalCleanupStrategy);
        Assert.Null(cleanupStrategies.IncrementalCleanupStrategy);
    }

    /// <summary>In Java, a configuration that is already built gets the later cleanup
    /// strategies.</summary>
    [Fact]
    public void TestBuilderUsedAgain()
    {
        Builder builder = NewBuilder(TimeSpan.FromSeconds(1)).DisableCleanupInBackground();
        CleanupStrategies first = builder.Build().GetCleanupStrategies();

        CleanupStrategies second = builder
            .CleanupFullSnapshot()
            .CleanupIncrementally(10, true)
            .CleanupInRocksdbCompactFilter(100)
            .Build()
            .GetCleanupStrategies();

        Assert.False(first.InFullSnapshot);
        Assert.Null(first.IncrementalCleanupStrategy);
        Assert.Null(first.RocksdbCompactFilterCleanupStrategy);
        Assert.True(second.InFullSnapshot);
        Assert.NotNull(second.IncrementalCleanupStrategy);
        Assert.NotNull(second.RocksdbCompactFilterCleanupStrategy);
    }

    [Fact]
    public void TestNullConfig()
    {
        Assert.Throws<ArgumentNullException>("config", () => NewBuilder(null!));
    }
}
