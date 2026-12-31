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

using FlinkNet.Runtime.Checkpoint;
using Xunit;

namespace FlinkNet.Tests.Runtime.Checkpoint;

/// <summary>Tests for <see cref="SubTaskInitializationMetrics"/>.</summary>
public class SubTaskInitializationMetricsTest
{
    [Fact]
    public void TestBuildingInvalidMetrics()
    {
        Assert.Throws<ArgumentOutOfRangeException>(
            () => new SubTaskInitializationMetricsBuilder(10).Build(9));
        Assert.Throws<ArgumentOutOfRangeException>(
            () => new SubTaskInitializationMetricsBuilder(-1).Build(50));
    }

    [Fact]
    public void TestDurationMetrics()
    {
        var subTaskInitializationMetricsBuilder = new SubTaskInitializationMetricsBuilder(10);

        subTaskInitializationMetricsBuilder.AddDurationMetric("A", 20);
        subTaskInitializationMetricsBuilder.AddDurationMetric("B", 10);

        Assert.Equal(
            new Dictionary<string, long> { ["A"] = 20, ["B"] = 10 },
            subTaskInitializationMetricsBuilder.Build(50).DurationMetrics);
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestSumAndStatus()
    {
        SubTaskInitializationMetricsBuilder builder = new SubTaskInitializationMetricsBuilder(10)
            .AddDurationMetric("A", 20)
            .AddDurationMetric("A", 3);

        SubTaskInitializationMetrics failed = builder.Build(10);
        builder.SetStatus(InitializationStatus.Completed).AddDurationMetric("A", 100);

        Assert.Equal(23, failed.DurationMetrics["A"]);
        Assert.Equal((10, 10), (failed.StartTs, failed.EndTs));
        Assert.Equal((10, 12), (builder.Build(12).StartTs, builder.Build(12).EndTs));
        Assert.Equal(InitializationStatus.Failed, failed.Status);
        Assert.Equal(InitializationStatus.Completed, builder.Build().Status);
        Assert.Equal(123, builder.Build().DurationMetrics["A"]);
        Assert.Equal(
            failed,
            new SubTaskInitializationMetrics(
                10, 10, new Dictionary<string, long> { ["A"] = 23 }, InitializationStatus.Failed));
        Assert.False(failed.Equals(builder.Build(10)));
    }
}
