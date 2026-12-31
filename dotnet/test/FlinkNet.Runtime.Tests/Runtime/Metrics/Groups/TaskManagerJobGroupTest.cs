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
using FlinkNet.Configuration;
using FlinkNet.Runtime.ExecutionGraphs;
using FlinkNet.Runtime.Metrics;
using FlinkNet.Runtime.Metrics.Dump;
using FlinkNet.Runtime.Metrics.Groups;
using FlinkNet.Tests.Runtime.Metrics.Util;
using Xunit;

namespace FlinkNet.Tests.Runtime.Metrics.Groups;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>Tests for the <see cref="TaskManagerJobMetricGroup"/>.</summary>
public class TaskManagerJobGroupTest
{
    private readonly JobID _jobId = new();

    [Fact]
    public void TestGenerateScopeDefault()
    {
        TaskManagerJobMetricGroup group = CreateGroup(new TestingMetricRegistry());
        Assert.Equal(
            new[] { "theHostName", "taskmanager", "test-tm-id", "myJobName" },
            group.GetScopeComponents());
        Assert.Equal("theHostName.taskmanager.test-tm-id.myJobName.name", group.GetMetricIdentifier("name"));
    }

    [Fact]
    public void TestGenerateScopeCustom()
    {
        var config = new Configuration();
        config.Set(MetricOptions.ScopeNamingTm, "abc");
        config.Set(MetricOptions.ScopeNamingTmJob, "some-constant.<job_name>");
        TaskManagerJobMetricGroup group = CreateGroup(new TestingMetricRegistry(config));

        Assert.Equal(new[] { "some-constant", "myJobName" }, group.GetScopeComponents());
        Assert.Equal("some-constant.myJobName.name", group.GetMetricIdentifier("name"));
    }

    [Fact]
    public void TestGenerateScopeCustomWildcard()
    {
        var config = new Configuration();
        config.Set(MetricOptions.ScopeNamingTm, "peter.<tm_id>");
        config.Set(MetricOptions.ScopeNamingTmJob, "*.some-constant.<job_id>");
        TaskManagerJobMetricGroup group = CreateGroup(new TestingMetricRegistry(config));

        Assert.Equal(
            new[] { "peter", "test-tm-id", "some-constant", _jobId.ToString() },
            group.GetScopeComponents());
        Assert.Equal($"peter.test-tm-id.some-constant.{_jobId}.name", group.GetMetricIdentifier("name"));
    }

    [Fact]
    public void TestCreateQueryServiceMetricInfo()
    {
        QueryScopeInfo.JobQueryScopeInfo info =
            CreateGroup(new TestingMetricRegistry()).CreateQueryServiceMetricInfo(new DummyCharacterFilter());
        Assert.Empty(info.Scope);
        Assert.Equal(_jobId.ToString(), info.JobID);
    }

    /// <summary>Not in Java: a task that has ended can be added again.</summary>
    [Fact]
    public void TestTasksOfTheJob()
    {
        TaskManagerJobMetricGroup group = CreateGroup(new TestingMetricRegistry());
        ExecutionAttemptID executionId = ExecutionAttemptID.RandomId();
        TaskMetricGroup ended = group.AddTask(executionId, "task")!;
        Assert.Same(ended, group.AddTask(executionId, "task"));

        ended.Close();
        TaskMetricGroup again = group.AddTask(executionId, "task")!;
        TaskMetricGroup other = group.AddTask(ExecutionAttemptID.RandomId(), "other task")!;
        Assert.NotSame(ended, again);

        group.Close();
        Assert.True(again.IsClosed);
        Assert.True(other.IsClosed);
        Assert.Null(group.AddTask(executionId, "task"));
    }

    private TaskManagerJobMetricGroup CreateGroup(IMetricRegistry registry) =>
        new(registry, new TaskManagerMetricGroup(registry, "theHostName", "test-tm-id"), _jobId, "myJobName");
}
