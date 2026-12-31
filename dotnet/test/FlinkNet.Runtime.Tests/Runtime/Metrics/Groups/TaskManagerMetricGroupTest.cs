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

using FlinkNet.Api.Common;
using FlinkNet.Runtime.Metrics;
using FlinkNet.Runtime.Metrics.Groups;
using Xunit;

namespace FlinkNet.Tests.Runtime.Metrics.Groups;

/// <summary><see cref="TaskManagerMetricGroup"/> test.</summary>
public class TaskManagerMetricGroupTest
{
    private const string JobName = "test job";

    private readonly JobID _jobId = new();

    private readonly TaskManagerMetricGroup _metricGroup =
        new(NoOpMetricRegistry.Instance, "testHost", "testTm");

    [Fact]
    public void TestGetSameJob()
    {
        Assert.Same(_metricGroup.AddJob(_jobId, JobName), _metricGroup.AddJob(_jobId, JobName));
        Assert.Same(_metricGroup.AddJob(_jobId, JobName), _metricGroup.GetJobMetricsGroup(_jobId));
        Assert.NotSame(
            _metricGroup.AddJob(new JobID(), "another job"), _metricGroup.AddJob(_jobId, JobName));
    }

    [Fact]
    public void TestReCreateAfterRemoval()
    {
        TaskManagerJobMetricGroup oldGroup = _metricGroup.AddJob(_jobId, JobName);
        _metricGroup.RemoveJobMetricsGroup(_jobId);
        Assert.NotSame(oldGroup, _metricGroup.AddJob(_jobId, JobName));
    }

    [Fact]
    public void TestCloseOnRemove()
    {
        TaskManagerJobMetricGroup jobGroup = _metricGroup.AddJob(_jobId, JobName);
        _metricGroup.RemoveJobMetricsGroup(_jobId);
        Assert.True(jobGroup.IsClosed);
    }

    [Fact]
    public void TestCloseWithoutRemoval()
    {
        TaskManagerJobMetricGroup jobGroup = _metricGroup.AddJob(_jobId, JobName);
        _metricGroup.Close();
        Assert.True(jobGroup.IsClosed);
    }

    [Fact]
    public void TestRemoveNullJobID() => _metricGroup.RemoveJobMetricsGroup(null);

    [Fact]
    public void TestRemoveInvalidJobID() => _metricGroup.RemoveJobMetricsGroup(_jobId);

    /// <summary>Not in Java: a job without a name gets its id as name.</summary>
    [Theory]
    [InlineData(null)]
    [InlineData("")]
    public void TestJobWithoutName(string? name) =>
        Assert.Equal(_jobId.ToString(), _metricGroup.AddJob(_jobId, name).JobName);
}
