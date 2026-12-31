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
using FlinkNet.Metrics;
using FlinkNet.Runtime.ClusterFramework.Types;
using FlinkNet.Runtime.Metrics;
using FlinkNet.Runtime.Metrics.Groups;
using FlinkNet.Runtime.Metrics.Scope;
using FlinkNet.Tests.Runtime.Metrics.Util;
using Xunit;

namespace FlinkNet.Tests.Runtime.Metrics.Groups;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>Tests for the <see cref="AbstractMetricGroup"/>. Java also tests here how the registry passes the
/// index of a reporter, which isn't ported yet.</summary>
public class AbstractMetricGroupTest
{
    private static readonly ICharacterFilter FilterB = new DummyCharacterFilter("B", "X");

    private static readonly ICharacterFilter FilterC = new DummyCharacterFilter("C", "X");

    /// <summary>Verifies that no NullReferenceException is thrown when
    /// <see cref="AbstractMetricGroup.GetAllVariables()"/> is called and the parent is null.</summary>
    [Fact]
    public void TestGetAllVariables() =>
        Assert.Empty(
            new MetricGroupTest.DummyAbstractMetricGroup(NoOpMetricRegistry.Instance).GetAllVariables());

    [Fact]
    public void TestGetAllVariablesWithOutExclusions()
    {
        var group = new TaskManagerMetricGroup(NoOpMetricRegistry.Instance, "host", "id");
        Assert.Contains(ScopeFormat.ScopeHost, group.GetAllVariables());
    }

    /// <summary>In Java, the result of a call with an invalid index is also the one of the next call without
    /// exclusions.</summary>
    [Fact]
    public void TestGetAllVariablesWithExclusions()
    {
        var group = new TaskManagerMetricGroup(NoOpMetricRegistry.Instance, "host", "id");
        Assert.Equal(
            [ScopeFormat.ScopeTaskManagerId],
            group.GetAllVariables(-1, new HashSet<string> { ScopeFormat.ScopeHost }).Keys);
        Assert.Contains(ScopeFormat.ScopeHost, group.GetAllVariables());
    }

    [Fact]
    public void TestGetAllVariablesWithExclusionsForReporters()
    {
        IMetricRegistry registry = new TestingMetricRegistry { NumberReporters = 2 };
        var group = new GroupWithVariables(registry);
        IDictionary<string, string> all = group.GetAllVariables(-1, new HashSet<string>());
        Assert.Equal(2, all.Count);

        IDictionary<string, string> first = group.GetAllVariables(0, new HashSet<string> { "k1" });
        Assert.Equal(["k2"], first.Keys);
        Assert.Equal(["k1"], group.GetAllVariables(1, new HashSet<string> { "k2" }).Keys);

        // not in Java: the variables of a reporter are only calculated once
        Assert.Same(first, group.GetAllVariables(0, new HashSet<string> { "k1" }));
        Assert.Same(all, group.GetAllVariables());
        Assert.Same(all, group.GetAllVariables(0, new HashSet<string>()));
        Assert.Equal(["k1"], group.GetAllVariables(2, new HashSet<string> { "k2" }).Keys);
    }

    // ========================================================================
    // Scope Caching
    // ========================================================================

    [Fact]
    public void TestScopeCachingForMultipleReporters()
    {
        var config = new Configuration();
        config.Set(MetricOptions.ScopeNamingTm, "A.B.C.D");
        var registry = new TestingMetricRegistry(config) { NumberReporters = 2 };
        TaskManagerMetricGroup group = CreateTaskManagerMetricGroup(registry);

        // the first call determines which filter is applied to all future calls; in this case no filter is
        // used at all
        Assert.Equal("A-B-C-D-1", group.GetMetricIdentifier("1", ICharacterFilter.NoOpFilter, 0, '-'));

        // from now on the scope string is cached and should not be reliant on the given filter
        Assert.Equal("A-B-C-D-1", group.GetMetricIdentifier("1", FilterC, 0, '-'));

        // the metric name however is still affected by the filter as it is not cached
        Assert.Equal("A-B-C-D-4", group.GetMetricIdentifier("1", new DummyCharacterFilter("1", "4"), 0, '-'));

        // the other reporter has its own scope
        Assert.Equal("A!X!C!D!1", group.GetMetricIdentifier("1", FilterB, 1, '!'));
        Assert.Equal("A!X!C!D!1", group.GetMetricIdentifier("1", FilterC, 1, '!'));

        // not in Java: nothing is cached without a reporter
        Assert.Equal("A!X!C!D!1", group.GetMetricIdentifier("1", FilterB, 2, '!'));
        Assert.Equal("A!B!X!D!1", group.GetMetricIdentifier("1", FilterC, 2, '!'));
    }

    [Fact]
    public void TestLogicalScopeCachingForMultipleReporters()
    {
        var registry = new TestingMetricRegistry { NumberReporters = 2 };
        var group = (AbstractMetricGroup)CreateTaskManagerMetricGroup(registry).AddGroup("B").AddGroup("C");

        Assert.Equal("taskmanager-X-C", group.GetLogicalScope(FilterB, '-', 0));
        Assert.Equal("taskmanager,B,X", group.GetLogicalScope(FilterC, ',', 1));

        // not in Java: the scopes are cached
        Assert.Equal("taskmanager-X-C", group.GetLogicalScope(FilterC, ',', 0));
        Assert.Equal("taskmanager.B.X", group.GetLogicalScope(FilterC));
        Assert.Equal("taskmanager,B,X", group.GetLogicalScope(FilterC, ',', 2));
    }

    [Fact]
    public void TestScopeGenerationWithoutReporters()
    {
        var config = new Configuration();
        config.Set(MetricOptions.ScopeNamingTm, "A.B.C.D");
        TaskManagerMetricGroup group = CreateTaskManagerMetricGroup(new TestingMetricRegistry(config));

        // default delimiter should be used
        Assert.Equal("A.B.X.D.1", group.GetMetricIdentifier("1", FilterC));

        // no caching should occur
        Assert.Equal("A.X.C.D.1", group.GetMetricIdentifier("1", FilterB));

        // invalid reporter indices do not throw errors
        Assert.Equal("A.X.C.D.1", group.GetMetricIdentifier("1", FilterB, -1, '.'));
        Assert.Equal("A.X.C.D.1", group.GetMetricIdentifier("1", FilterB, 2, '.'));
    }

    [Fact]
    public async Task TestGetAllVariablesDoesNotDeadlock()
    {
        using var parentBlocked = new ManualResetEventSlim();
        using var childBlocked = new ManualResetEventSlim();
        using var releaseParent = new ManualResetEventSlim();
        using var releaseChild = new ManualResetEventSlim();
        var registry = new TestingMetricRegistry
        {
            RegisterConsumer = (_, metricName, group) =>
            {
                bool isParent = metricName == "parent_counter";
                (isParent ? parentBlocked : childBlocked).Set();
                (isParent ? releaseParent : releaseChild).Wait();
                group.GetAllVariables();
            },
        };
        var parent = new GenericMetricGroup(
            registry, UnregisteredMetricGroups.CreateUnregisteredTaskManagerMetricGroup(), "parent");
        IMetricGroup child = parent.AddGroup("child");

        // have both threads block in the registry, so they acquire the lock of their respective group
        Task childTask = Task.Run(() => child.Counter("child_counter"));
        childBlocked.Wait();
        Task parentTask = Task.Run(() => parent.Counter("parent_counter"));
        parentBlocked.Wait();

        // the parent remains blocked to simulate the child holding some lock in the registry/reporter. The
        // child continues and calls GetAllVariables(), which would block if it acquired the locks of all
        // parent groups.
        releaseChild.Set();
        await childTask.WaitAsync(TimeSpan.FromSeconds(30));
        releaseParent.Set();
        await parentTask;
    }

    private static TaskManagerMetricGroup CreateTaskManagerMetricGroup(IMetricRegistry registry) =>
        TaskManagerMetricGroup.CreateTaskManagerMetricGroup(registry, "host", new ResourceID("id"));

    private sealed class GroupWithVariables(IMetricRegistry registry)
        : GenericMetricGroup(registry, null, "test")
    {
        protected override void PutVariables(IDictionary<string, string> variables)
        {
            variables["k1"] = "v1";
            variables["k2"] = "v2";
        }
    }
}
