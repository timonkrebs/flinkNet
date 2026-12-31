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
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.Metrics;
using FlinkNet.Runtime.Metrics.Dump;
using FlinkNet.Runtime.Metrics.Groups;
using FlinkNet.Runtime.Metrics.Scope;
using FlinkNet.Tests.Runtime.ExecutionGraphs;
using FlinkNet.Tests.Runtime.Metrics.Util;
using Xunit;

namespace FlinkNet.Tests.Runtime.Metrics.Groups;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>Tests for the <see cref="TaskMetricGroup"/>.</summary>
public class TaskMetricGroupTest
{
    private readonly JobID _jobId = new();

    private readonly JobVertexID _vertexId = new();

    private readonly ExecutionAttemptID _executionId;

    public TaskMetricGroupTest() =>
        _executionId = ExecutionGraphTestUtils.CreateExecutionAttemptId(_vertexId, 13, 2);

    // ------------------------------------------------------------------------
    //  scope tests
    // -----------------------------------------------------------------------

    [Fact]
    public void TestGenerateScopeDefault()
    {
        TaskMetricGroup taskGroup = CreateGroup(new TestingMetricRegistry());
        Assert.Equal(
            new[] { "theHostName", "taskmanager", "test-tm-id", "myJobName", "aTaskName", "13" },
            taskGroup.GetScopeComponents());
        Assert.Equal(
            "theHostName.taskmanager.test-tm-id.myJobName.aTaskName.13.name",
            taskGroup.GetMetricIdentifier("name"));
    }

    [Fact]
    public void TestGenerateScopeCustom()
    {
        var config = new Configuration();
        config.Set(MetricOptions.ScopeNamingTm, "abc");
        config.Set(MetricOptions.ScopeNamingTmJob, "def");
        config.Set(MetricOptions.ScopeNamingTask, "<tm_id>.<job_id>.<task_id>.<task_attempt_id>");
        TaskMetricGroup taskGroup = CreateGroup(new TestingMetricRegistry(config));

        Assert.Equal(
            new[] { "test-tm-id", _jobId.ToString(), _vertexId.ToString(), _executionId.ToString() },
            taskGroup.GetScopeComponents());
        Assert.Equal(
            $"test-tm-id.{_jobId}.{_vertexId}.{_executionId}.name", taskGroup.GetMetricIdentifier("name"));
    }

    [Fact]
    public void TestGenerateScopeWilcard()
    {
        var config = new Configuration();
        config.Set(MetricOptions.ScopeNamingTask, "*.<task_attempt_id>.<subtask_index>");
        TaskMetricGroup taskGroup = CreateGroup(new TestingMetricRegistry(config));

        Assert.Equal(
            new[] { "theHostName", "taskmanager", "test-tm-id", "myJobName", _executionId.ToString(), "13" },
            taskGroup.GetScopeComponents());
        Assert.Equal(
            $"theHostName.taskmanager.test-tm-id.myJobName.{_executionId}.13.name",
            taskGroup.GetMetricIdentifier("name"));
    }

    [Fact]
    public void TestCreateQueryServiceMetricInfo()
    {
        QueryScopeInfo info =
            CreateGroup(new TestingMetricRegistry()).CreateQueryServiceMetricInfo(new DummyCharacterFilter());
        Assert.Equal(
            new QueryScopeInfo.TaskQueryScopeInfo(_jobId.ToString(), _vertexId.ToString(), 13, 2), info);
    }

    [Fact]
    public void TestTaskMetricGroupCleanup()
    {
        int numRegisteredMetrics = 0;
        var registry = new TestingMetricRegistry
        {
            RegisterConsumer = (_, _, _) => numRegisteredMetrics++,
            UnregisterConsumer = (_, _, _) => numRegisteredMetrics--,
        };
        TaskMetricGroup taskGroup = CreateGroup(registry);

        // the io metric should have registered predefined metrics
        int ofTask = numRegisteredMetrics;
        Assert.True(ofTask > 0);

        // not in Java: an operator is only added once
        InternalOperatorMetricGroup operatorGroup = taskGroup.GetOrAddOperator("operator");
        int ofOperator = numRegisteredMetrics - ofTask;
        Assert.True(ofOperator > 0);
        Assert.Same(operatorGroup, taskGroup.GetOrAddOperator("operator"));
        Assert.NotSame(operatorGroup, taskGroup.GetOrAddOperator("another"));
        Assert.NotSame(
            operatorGroup,
            taskGroup.GetOrAddOperator(new OperatorID(), "operator", new Dictionary<string, string>()));
        Assert.Equal(ofTask + (3 * ofOperator), numRegisteredMetrics);

        taskGroup.Close();

        // now all registered metrics should have been unregistered
        Assert.Equal(0, numRegisteredMetrics);
        Assert.True(operatorGroup.IsClosed);
    }

    /// <summary>In Java without the names of the parts of a sink.</summary>
    [Theory]
    [InlineData("", 80)]
    [InlineData(": Writer", 72)]
    [InlineData(": Committer", 69)]
    [InlineData(": Other", 80)]
    public void TestOperatorNameTruncation(string suffix, int length)
    {
        var config = new Configuration();
        config.Set(MetricOptions.ScopeNamingOperator, ScopeFormat.ScopeOperatorName);
        TaskMetricGroup taskGroup = CreateGroup(new TestingMetricRegistry(config));

        string originalName = new string('-', 100) + suffix;
        string storedName = taskGroup.GetOrAddOperator(originalName).GetScopeComponents()[0];
        Assert.Equal(new string('-', length) + (length == 80 ? "" : suffix), storedName);
        Assert.Equal(80, storedName.Length);
    }

    /// <summary>Not in Java: the metrics of a task that isn't registered.</summary>
    [Fact]
    public void TestUnregisteredMetricGroups()
    {
        TaskMetricGroup taskGroup = UnregisteredMetricGroups.CreateUnregisteredTaskMetricGroup();
        Assert.Equal(
            "UnregisteredHost.taskmanager.0.UnregisteredJob.UnregisteredTask.0.name",
            taskGroup.GetMetricIdentifier("name"));
        InternalOperatorMetricGroup operatorGroup = taskGroup.GetOrAddOperator("name");
        Assert.Same(taskGroup, operatorGroup.TaskMetricGroup);
        Assert.NotSame(operatorGroup, taskGroup.GetOrAddOperator("name"));
        Assert.Equal(
            "UnregisteredHost.taskmanager.0.UnregisteredJob.UnregisteredOperator.0.name",
            UnregisteredMetricGroups.CreateUnregisteredOperatorMetricGroup().GetMetricIdentifier("name"));
        TaskManagerJobMetricGroup jobGroup =
            UnregisteredMetricGroups.CreateUnregisteredTaskManagerJobMetricGroup();
        Assert.NotSame(jobGroup.AddTask(_executionId, "task"), jobGroup.AddTask(_executionId, "task"));
    }

    private TaskMetricGroup CreateGroup(IMetricRegistry registry) =>
        new TaskManagerMetricGroup(registry, "theHostName", "test-tm-id")
            .AddJob(_jobId, "myJobName")
            .AddTask(_executionId, "aTaskName")!;
}
