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
using FlinkNet.Metrics;
using FlinkNet.Runtime.ExecutionGraphs;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.Metrics;
using FlinkNet.Runtime.Metrics.Dump;
using FlinkNet.Runtime.Metrics.Groups;
using FlinkNet.Runtime.Metrics.Scope;
using FlinkNet.Tests.Runtime.ExecutionGraphs;
using FlinkNet.Tests.Runtime.Metrics.Util;
using FlinkNet.Tests.TestUtils.Logging;
using Microsoft.Extensions.Logging;
using Xunit;

namespace FlinkNet.Tests.Runtime.Metrics.Groups;

/// <summary>Tests for the <see cref="IMetricGroup"/>. Contains Java's <c>MetricGroupRegistrationTest</c> as
/// well.</summary>
public class MetricGroupTest
{
    private const string Key = "key";

    private const string Value = "value";

    private readonly TestingMetricRegistry _registry = new();

    private readonly GenericMetricGroup _root;

    public MetricGroupTest() =>
        _root = new GenericMetricGroup(_registry, new DummyAbstractMetricGroup(_registry), "root");

    [Fact]
    public void SameGroupOnNameCollision() =>
        Assert.Same(_root.AddGroup("sometestname"), _root.AddGroup("sometestname"));

    /// <summary>Verifies the basic behavior when defining user-defined variables.</summary>
    [Fact]
    public void TestUserDefinedVariable()
    {
        IMetricGroup group = _root.AddGroup(Key, Value);

        Assert.Equal(Value, group.GetAllVariables()[ScopeFormat.AsVariable(Key)]);
        Assert.Equal("root.key.value.metric", group.GetMetricIdentifier("metric"));
        Assert.Equal("foo.root.key", GetLogicalScope(group));
    }

    /// <summary>Verifies that calling <see cref="IMetricGroup.AddGroup(string, string)"/> on a
    /// <see cref="GenericKeyMetricGroup"/> goes through the generic code path.</summary>
    [Fact]
    public void TestUserDefinedVariableOnKeyGroup()
    {
        _root.AddGroup("key1", "value1");
        IMetricGroup group = _root.AddGroup("key1").AddGroup("key2", "value2");

        Assert.Empty(group.GetAllVariables());
        Assert.Equal("root.key1.key2.value2.metric", group.GetMetricIdentifier("metric"));
        Assert.Equal("foo.root.key1.key2.value2", GetLogicalScope(group));
    }

    /// <summary>Verifies that calling <see cref="IMetricGroup.AddGroup(string, string)"/> if a generic group
    /// with the key name already exists goes through the generic code path.</summary>
    [Fact]
    public void TestNameCollisionForKeyAfterGenericGroup()
    {
        _root.AddGroup(Key);
        AssertGenericGroup(_root.AddGroup(Key, Value));
    }

    /// <summary>Verifies that calling <see cref="IMetricGroup.AddGroup(string, string)"/> if a generic group
    /// with the key and value name already exists goes through the generic code path.</summary>
    [Fact]
    public void TestNameCollisionForKeyAndValueAfterGenericGroup()
    {
        _root.AddGroup(Key).AddGroup(Value);
        AssertGenericGroup(_root.AddGroup(Key, Value));
    }

    /// <summary>Verifies that existing key/value groups are returned when calling
    /// <see cref="IMetricGroup.AddGroup(string)"/>.</summary>
    [Fact]
    public void TestNameCollisionAfterKeyValueGroup()
    {
        _root.AddGroup(Key, Value);
        IMetricGroup group = _root.AddGroup(Key).AddGroup(Value);

        Assert.Equal(Value, group.GetAllVariables()[ScopeFormat.AsVariable(Key)]);
        Assert.Equal("root.key.value.metric", group.GetMetricIdentifier("metric"));
        Assert.Equal("foo.root.key", GetLogicalScope(group));
    }

    /// <summary>Verifies that calling
    /// <see cref="AbstractMetricGroup.GetLogicalScope(ICharacterFilter, char, int)"/> on
    /// <see cref="GenericValueMetricGroup"/> should ignore value as well.</summary>
    [Fact]
    public void TestLogicalScopeShouldIgnoreValueGroupName()
    {
        var registry = new TestingMetricRegistry { NumberReporters = 1 };
        var root = new GenericMetricGroup(registry, new DummyAbstractMetricGroup(registry), "root");

        var group = (AbstractMetricGroup)root.AddGroup(Key, Value);

        Assert.Equal("foo.root.key", group.GetLogicalScope(ICharacterFilter.NoOpFilter, '.', 0));
    }

    [Fact]
    public void ClosedGroupDoesNotRegisterMetrics()
    {
        FailOnRegister();
        Assert.False(_root.IsClosed);

        _root.Close();
        Assert.True(_root.IsClosed);

        // these will fail is the registration is propagated
        _root.Counter("testcounter");
        _root.Gauge("testgauge", new FuncGauge<object?>(() => null));
    }

    [Fact]
    public void ClosedGroupCreatesClosedGroups()
    {
        FailOnRegister();
        Assert.False(_root.IsClosed);

        _root.Close();
        Assert.True(_root.IsClosed);

        Assert.True(((AbstractMetricGroup)_root.AddGroup("test subgroup")).IsClosed);
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void ClosingAGroupClosesItsSubgroups()
    {
        var unregistered = new List<string>();
        _registry.UnregisterConsumer = (_, name, group) => unregistered.Add(group.GetMetricIdentifier(name));
        IMetricGroup subGroup = _root.AddGroup("a").AddGroup("b");
        subGroup.Counter("counter");

        _root.Close();

        Assert.True(((AbstractMetricGroup)subGroup).IsClosed);
        Assert.Equal(["root.a.b.counter"], unregistered);
    }

    [Fact]
    public void AddClosedGroupReturnsNewGroupInstance()
    {
        FailOnRegister();
        var subGroup = (AbstractMetricGroup)_root.AddGroup("subGroup");
        Assert.False(subGroup.IsClosed);

        subGroup.Close();
        Assert.True(subGroup.IsClosed);

        Assert.False(((AbstractMetricGroup)_root.AddGroup("subGroup")).IsClosed);
        Assert.True(subGroup.IsClosed);
    }

    [Fact]
    public void TolerateMetricNameCollisions()
    {
        using var logger = new LoggerAuditing(typeof(IMetricGroup), LogLevel.Warning);
        var registered = new List<IMetric>();
        _registry.RegisterConsumer = (metric, _, _) => registered.Add(metric);

        ICounter first = _root.Counter("abctestname");
        ICounter second = _root.Counter("abctestname");

        Assert.NotSame(first, second);
        Assert.Equal([first], registered);
        Assert.Equal(
            [
                "Name collision: Group already contains a Metric with the name 'abctestname'. Metric will not"
                    + " be reported.[root]",
            ],
            GetMessagesOfThisTest(logger));
    }

    [Fact]
    public void TolerateMetricAndGroupNameCollisions()
    {
        using var logger = new LoggerAuditing(typeof(IMetricGroup), LogLevel.Warning);
        IMetricGroup group = _root.AddGroup("a").AddGroup("b");

        Assert.NotNull(group.AddGroup("abctestname"));
        Assert.NotNull(group.Counter("abctestname"));
        // not in Java: the other way around, and without a metric
        Assert.NotNull(group.Counter("other"));
        Assert.NotNull(group.AddGroup("other"));
        group.Counter<ICounter>("missing", null!);

        Assert.Equal(
            [
                "Name collision: Adding a metric with the same name as a metric subgroup: 'abctestname'."
                    + " Metric might not get properly reported. [root, a, b]",
                "Name collision: Adding a metric subgroup with the same name as an existing metric: 'other'."
                    + " Metric might not get properly reported. [root, a, b]",
                "Ignoring attempted registration of a metric due to being null for name missing.",
            ],
            GetMessagesOfThisTest(logger));
    }

    [Fact]
    public void TestCreateQueryServiceMetricInfo()
    {
        var jobId = new JobID();
        var vertexId = new JobVertexID();
        ExecutionAttemptID executionId = ExecutionGraphTestUtils.CreateExecutionAttemptId(vertexId, 4, 5);
        TaskMetricGroup task = new TaskManagerMetricGroup(_registry, "host", "id")
            .AddJob(jobId, "jobname").AddTask(executionId, "taskName")!;
        var userGroup1 = new GenericMetricGroup(_registry, task, "hello");
        var userGroup2 = new GenericMetricGroup(_registry, userGroup1, "world");

        var expected = new QueryScopeInfo.TaskQueryScopeInfo(
            jobId.ToString(), vertexId.ToString(), 4, 5, "hello");
        QueryScopeInfo info = userGroup1.CreateQueryServiceMetricInfo(new DummyCharacterFilter());
        Assert.Equal(expected, info);
        Assert.Equal("QueryScopeInfo{scope='hello', category='3'}", info.ToString());
        Assert.Equal(
            expected with { Scope = "hello.world" },
            userGroup2.CreateQueryServiceMetricInfo(new DummyCharacterFilter()));
    }

    // ------------------------------------------------------------------------
    //  MetricGroupRegistrationTest
    // ------------------------------------------------------------------------

    /// <summary>Verifies that group methods instantiate the correct metric with the given name.</summary>
    [Fact]
    public void TestMetricInstantiation()
    {
        var registered = new List<(IMetric, string, AbstractMetricGroup)>();
        _registry.RegisterConsumer = (metric, name, group) => registered.Add((metric, name, group));
        var unregistered = new List<(IMetric, string, AbstractMetricGroup)>();
        _registry.UnregisterConsumer = (metric, name, group) => unregistered.Add((metric, name, group));

        ICounter counter = _root.Counter("counter");
        IGauge<int> gauge = _root.Gauge("gauge", new FuncGauge<int>(() => 1));
        DescriptiveStatisticsHistogram histogram =
            _root.Histogram("histogram", new DescriptiveStatisticsHistogram(1));
        MeterView meter = _root.Meter("meter", new MeterView(60));

        Assert.Equal(
            [
                (counter, "counter", _root), (gauge, "gauge", _root), (histogram, "histogram", _root),
                (meter, "meter", _root),
            ],
            registered);

        // not in Java: they are removed only once
        _root.Close();
        _root.Close();
        Assert.Equal(registered, unregistered);
    }

    /// <summary>Verifies that when attempting to create a group with the name of an existing one the existing
    /// one will be returned instead.</summary>
    [Fact]
    public void TestDuplicateGroupName()
    {
        var root = new TaskManagerMetricGroup(_registry, "host", "id");
        IMetricGroup group = root.AddGroup("group");
        Assert.Same(group, root.AddGroup("group"));
        Assert.Same(group, root.AddGroup("group"));
    }

    // ------------------------------------------------------------------------

    private static void AssertGenericGroup(IMetricGroup group)
    {
        Assert.Empty(group.GetAllVariables());
        Assert.Equal("root.key.value.metric", group.GetMetricIdentifier("metric"));
        Assert.Equal("foo.root.key.value", GetLogicalScope(group));
    }

    /// <summary>Leaves out the messages of tests that run at the same time.</summary>
    private static IEnumerable<string> GetMessagesOfThisTest(LoggerAuditing logger) =>
        logger.Messages.Where(message =>
            message.Contains("'abctestname'") || message.Contains("'other'") || message.Contains("missing"));

    private static string GetLogicalScope(IMetricGroup group) =>
        ((AbstractMetricGroup)group).GetLogicalScope(new DummyCharacterFilter());

    private void FailOnRegister()
    {
        _registry.RegisterConsumer = (_, _, _) => Assert.Fail("Metric should never be registered");
        _registry.UnregisterConsumer = (_, _, _) => Assert.Fail("Metric should never be un-registered");
    }

    /// <summary>A dummy <see cref="AbstractMetricGroup"/> to be used when a group is required as an argument
    /// but not actually used.</summary>
    public class DummyAbstractMetricGroup(IMetricRegistry registry) : AbstractMetricGroup(registry, [], null)
    {
        protected internal override QueryScopeInfo CreateQueryServiceMetricInfo(ICharacterFilter filter) =>
            throw new NotSupportedException();

        protected internal override string GetGroupName(ICharacterFilter filter) => "foo";
    }
}
