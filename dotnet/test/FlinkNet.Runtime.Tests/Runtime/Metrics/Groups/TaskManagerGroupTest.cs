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
using FlinkNet.Runtime.ClusterFramework.Types;
using FlinkNet.Runtime.Metrics.Dump;
using FlinkNet.Runtime.Metrics.Groups;
using FlinkNet.Tests.Runtime.ExecutionGraphs;
using FlinkNet.Tests.Runtime.Metrics.Util;
using Xunit;

namespace FlinkNet.Tests.Runtime.Metrics.Groups;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>Tests for the <see cref="TaskManagerMetricGroup"/>.</summary>
public class TaskManagerGroupTest
{
    private readonly TestingMetricRegistry _registry = new();

    // ------------------------------------------------------------------------
    //  adding and removing jobs
    // ------------------------------------------------------------------------

    [Fact]
    public void AddAndRemoveJobs()
    {
        var group = TaskManagerMetricGroup.CreateTaskManagerMetricGroup(
            _registry, "localhost", ResourceID.Generate());
        var jobId1 = new JobID();
        var jobId2 = new JobID();

        TaskMetricGroup task11 = AddTask(group, jobId1, "testjob");
        TaskMetricGroup task12 = AddTask(group, jobId1, "testjob");
        TaskMetricGroup task21 = AddTask(group, jobId2, "anotherJob");

        Assert.Equal(2, group.NumRegisteredJobMetricGroups);
        Assert.False(task11.Parent.IsClosed);
        Assert.False(task12.Parent.IsClosed);
        Assert.False(task21.Parent.IsClosed);

        // close all for job 2 and one from job 1
        task11.Close();
        task21.Close();
        Assert.True(task11.IsClosed);
        Assert.True(task21.IsClosed);

        // job 1 should still be there
        Assert.False(task11.Parent.IsClosed);
        Assert.False(task12.Parent.IsClosed);

        // should keep TaskManagerJobMetricGroup open - slot isn't released yet
        Assert.False(task21.Parent.IsClosed);
        Assert.Equal(2, group.NumRegisteredJobMetricGroups);

        // add one more to job one, which should use the same TaskManagerJobMetricGroup
        TaskMetricGroup task13 = AddTask(group, jobId1, "testjob");
        Assert.Same(task11.Parent, task13.Parent);
        task12.Close();
        task13.Close();
    }

    [Fact]
    public void TestCloseClosesAll()
    {
        var group = TaskManagerMetricGroup.CreateTaskManagerMetricGroup(
            _registry, "localhost", ResourceID.Generate());
        var jobId1 = new JobID();
        TaskMetricGroup task11 = AddTask(group, jobId1, "testjob");
        TaskMetricGroup task12 = AddTask(group, jobId1, "testjob");
        TaskMetricGroup task21 = AddTask(group, new JobID(), "anotherJob");
        InternalOperatorMetricGroup operatorGroup = task21.GetOrAddOperator("operator");

        group.Close();

        Assert.True(task11.IsClosed);
        Assert.True(task12.IsClosed);
        Assert.True(task21.IsClosed);
        // not in Java
        Assert.True(operatorGroup.IsClosed);
        Assert.Null(task11.Parent.AddTask(ExecutionGraphTestUtils.CreateExecutionAttemptId(), "test"));
    }

    // ------------------------------------------------------------------------
    //  scope name tests
    // ------------------------------------------------------------------------

    [Fact]
    public void TestGenerateScopeDefault()
    {
        var group = TaskManagerMetricGroup.CreateTaskManagerMetricGroup(
            _registry, "localhost", new ResourceID("id"));
        Assert.Equal(new[] { "localhost", "taskmanager", "id" }, group.GetScopeComponents());
        Assert.Equal("localhost.taskmanager.id.name", group.GetMetricIdentifier("name"));
    }

    [Fact]
    public void TestGenerateScopeCustom()
    {
        var config = new Configuration();
        config.Set(MetricOptions.ScopeNamingTm, "constant.<host>.foo.<host>");
        var group = TaskManagerMetricGroup.CreateTaskManagerMetricGroup(
            new TestingMetricRegistry(config), "host", new ResourceID("id"));

        Assert.Equal(new[] { "constant", "host", "foo", "host" }, group.GetScopeComponents());
        Assert.Equal("constant.host.foo.host.name", group.GetMetricIdentifier("name"));
    }

    [Fact]
    public void TestCreateQueryServiceMetricInfo()
    {
        var group = TaskManagerMetricGroup.CreateTaskManagerMetricGroup(
            _registry, "host", new ResourceID("id", "description"));
        QueryScopeInfo.TaskManagerQueryScopeInfo info =
            group.CreateQueryServiceMetricInfo(new DummyCharacterFilter());
        Assert.Empty(info.Scope);
        Assert.Equal("id", info.TaskManagerID);
    }

    private static TaskMetricGroup AddTask(TaskManagerMetricGroup group, JobID jobId, string jobName) =>
        group.AddJob(jobId, jobName).AddTask(ExecutionGraphTestUtils.CreateExecutionAttemptId(), "test")!;
}
