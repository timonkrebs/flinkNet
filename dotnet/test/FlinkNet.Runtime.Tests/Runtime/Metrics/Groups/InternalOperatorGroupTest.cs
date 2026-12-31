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

using System.Collections.Immutable;
using FlinkNet.Api.Common;
using FlinkNet.Configuration;
using FlinkNet.Metrics.Groups;
using FlinkNet.Runtime.ClusterFramework.Types;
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

/// <summary>Tests for the <see cref="InternalOperatorMetricGroup"/>.</summary>
public class InternalOperatorGroupTest
{
    private static readonly ImmutableDictionary<string, string> NoVariables =
        ImmutableDictionary<string, string>.Empty;

    private readonly JobID _jobId = new();

    private readonly JobVertexID _vertexId = new();

    private readonly OperatorID _operatorId = new();

    [Fact]
    public void TestGenerateScopeDefault()
    {
        ImmutableDictionary<string, string> additionalVariables =
            NoVariables.Add("foo", "42").Add("bar", "44");
        InternalOperatorMetricGroup operatorGroup = CreateGroup(
            new TestingMetricRegistry { NumberReporters = 1 }, additionalVariables);

        Assert.Equal(
            new[] { "theHostName", "taskmanager", "test-tm-id", "myJobName", "myOpName", "11" },
            operatorGroup.GetScopeComponents());
        Assert.Equal(
            "theHostName.taskmanager.test-tm-id.myJobName.myOpName.11.name",
            operatorGroup.GetMetricIdentifier("name"));

        IDictionary<string, string> variables =
            operatorGroup.GetAllVariables(0, new HashSet<string> { "foo" });
        Assert.Equal("44", variables["bar"]);
        Assert.DoesNotContain("foo", variables);
        variables = operatorGroup.GetAllVariables();
        Assert.Equal("42", variables["foo"]);
        Assert.Equal("44", variables["bar"]);
    }

    [Fact]
    public void TestGenerateScopeCustom()
    {
        var config = new Configuration();
        config.Set(
            MetricOptions.ScopeNamingOperator, "<tm_id>.<job_id>.<task_id>.<operator_name>.<operator_id>");
        InternalOperatorMetricGroup operatorGroup =
            CreateGroup(new TestingMetricRegistry(config), NoVariables);

        Assert.Equal(
            new[] { "test-tm-id", $"{_jobId}", $"{_vertexId}", "myOpName", $"{_operatorId}" },
            operatorGroup.GetScopeComponents());
        Assert.Equal(
            $"test-tm-id.{_jobId}.{_vertexId}.myOpName.{_operatorId}.name",
            operatorGroup.GetMetricIdentifier("name"));
    }

    [Fact]
    public void TestIOMetricGroupInstantiation()
    {
        InternalOperatorMetricGroup operatorGroup = CreateGroup(new TestingMetricRegistry(), NoVariables);
        Assert.Same(operatorGroup.IOMetricGroup, ((IOperatorMetricGroup)operatorGroup).IOMetricGroup);
        Assert.NotNull(operatorGroup.IOMetricGroup.NumRecordsInCounter);
        Assert.NotNull(operatorGroup.IOMetricGroup.NumRecordsOutCounter);
    }

    /// <summary>Not in Java: the metrics that a reporter gets.</summary>
    [Fact]
    public void TestRegisteredMetrics()
    {
        var names = new List<string>();
        InternalOperatorMetricGroup operatorGroup = CreateGroup(
            new TestingMetricRegistry
            {
                RegisterConsumer = (_, name, group) =>
                {
                    if (group is InternalOperatorMetricGroup)
                    {
                        names.Add(name);
                    }
                },
            },
            NoVariables);

        Assert.Equal(
            [
                "numBytesIn",
                "numBytesInPerSecond",
                "numBytesOut",
                "numBytesOutPerSecond",
                "numRecordsIn",
                "numRecordsInPerSecond",
                "numRecordsOut",
                "numRecordsOutPerSecond",
            ],
            names.Order(StringComparer.Ordinal));
        Assert.NotNull(operatorGroup);
    }

    /// <summary>Not in Java: the task can take over the counters of its first and last operator.</summary>
    [Fact]
    public void TestReuseMetricsForTask()
    {
        InternalOperatorMetricGroup operatorGroup = CreateGroup(new TestingMetricRegistry(), NoVariables);
        InternalOperatorIOMetricGroup metrics = operatorGroup.IOMetricGroup;
        metrics.ReuseInputMetricsForTask();
        metrics.ReuseOutputMetricsForTask();
        metrics.ReuseBytesInputMetricsForTask();
        metrics.ReuseBytesOutputMetricsForTask();
        metrics.NumRecordsInCounter.Inc(1);
        metrics.NumRecordsOutCounter.Inc(2);
        metrics.NumBytesInCounter.Inc(3);
        metrics.NumBytesOutCounter.Inc(4);

        var taskGroup = (TaskMetricGroup)operatorGroup.TaskMetricGroup;
        Assert.Same(taskGroup.IOMetricGroup, operatorGroup.TaskIOMetricGroup);
        Assert.Equal(1, operatorGroup.TaskIOMetricGroup.NumRecordsInCounter.Count);
        Assert.Equal(2, operatorGroup.TaskIOMetricGroup.NumRecordsOutCounter.Count);
        Assert.Equal(3, operatorGroup.TaskIOMetricGroup.NumBytesInCounter.Count);
        Assert.Equal(4, operatorGroup.TaskIOMetricGroup.NumBytesOutCounter.Count);
        Assert.Equal(1, metrics.NumRecordsInRateMeter.Count);
        Assert.Equal(2, metrics.NumRecordsOutRate.Count);
    }

    [Fact]
    public void TestVariables()
    {
        InternalOperatorMetricGroup operatorGroup = CreateGroup(new TestingMetricRegistry(), NoVariables);
        string executionId = ((TaskMetricGroup)operatorGroup.TaskMetricGroup).ExecutionId.ToString();

        Assert.Equal(
            new Dictionary<string, string>
            {
                [ScopeFormat.ScopeHost] = "theHostName",
                [ScopeFormat.ScopeTaskManagerId] = "test-tm-id",
                [ScopeFormat.ScopeJobId] = _jobId.ToString(),
                [ScopeFormat.ScopeJobName] = "myJobName",
                [ScopeFormat.ScopeTaskVertexId] = _vertexId.ToString(),
                [ScopeFormat.ScopeTaskName] = "aTaskName",
                [ScopeFormat.ScopeTaskAttemptId] = executionId,
                [ScopeFormat.ScopeTaskSubtaskIndex] = "11",
                [ScopeFormat.ScopeTaskAttemptNum] = "0",
                [ScopeFormat.ScopeOperatorId] = _operatorId.ToString(),
                [ScopeFormat.ScopeOperatorName] = "myOpName",
            },
            operatorGroup.GetAllVariables());
    }

    [Fact]
    public void TestCreateQueryServiceMetricInfo()
    {
        InternalOperatorMetricGroup operatorGroup = CreateGroup(new TestingMetricRegistry(), NoVariables);
        var expected = new QueryScopeInfo.OperatorQueryScopeInfo(
            _jobId.ToString(), _vertexId.ToString(), 11, 0, "XOpName");
        Assert.Equal(
            expected, operatorGroup.CreateQueryServiceMetricInfo(new DummyCharacterFilter("my", "X")));
        Assert.Equal("", expected.Scope);
        Assert.Equal(QueryScopeInfo.InfoCategoryOperator, expected.Category);
    }

    private InternalOperatorMetricGroup CreateGroup(
        IMetricRegistry registry, ImmutableDictionary<string, string> additionalVariables)
    {
        ExecutionAttemptID executionId = ExecutionGraphTestUtils.CreateExecutionAttemptId(_vertexId, 11);
        return TaskManagerMetricGroup
            .CreateTaskManagerMetricGroup(registry, "theHostName", new ResourceID("test-tm-id"))
            .AddJob(_jobId, "myJobName")
            .AddTask(executionId, "aTaskName")!
            .GetOrAddOperator(_operatorId, "myOpName", additionalVariables);
    }
}
