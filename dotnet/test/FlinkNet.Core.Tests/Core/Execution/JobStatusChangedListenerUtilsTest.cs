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
using FlinkNet.Core.Execution;
using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Core.Execution;

using Configuration = FlinkNet.Configuration.Configuration;

public class JobStatusChangedListenerUtilsTest
{
    private static readonly string FactoryName = InstantiationUtil.GetPortableTypeName(typeof(TestFactory));

    [Fact]
    public void TestNoListeners()
    {
        var configuration = new Configuration();
        Assert.Empty(CreateListeners(configuration));

        configuration.Set(DeploymentOptions.JobStatusChangedListeners, []);
        Assert.Empty(CreateListeners(configuration));
    }

    /// <summary>A listener gets the configuration of the job, and an executor for slow operations.</summary>
    [Fact]
    public async Task TestCreateListeners()
    {
        // two factories, since an assembly follows the name of a class after a comma
        Configuration configuration = Configuration.FromMap(
            new Dictionary<string, string>
            {
                ["execution.job-status-changed-listeners"] = $"['{FactoryName}', '{FactoryName}']",
                ["test.address"] = "example",
            });
        TaskScheduler executor = new ConcurrentExclusiveSchedulerPair().ConcurrentScheduler;

        IList<IJobStatusChangedListener> listeners =
            JobStatusChangedListenerUtils.CreateJobStatusChangedListeners(configuration, executor);

        Assert.Equal(2, listeners.Count);
        Assert.NotSame(listeners[0], listeners[1]);
        var listener = Assert.IsType<TestListener>(listeners[0]);
        var cause = new IOException("broken");
        var jobId = new JobID();
        listener.OnEvent(
            new DefaultJobExecutionStatusEvent(jobId, "job", JobStatus.Running, JobStatus.Failing, cause));

        (string? address, TaskScheduler scheduler, IJobStatusChangedEvent received) =
            await listener.Received!;
        Assert.Equal("example", address);
        Assert.Same(executor, scheduler);
        var statusEvent = Assert.IsAssignableFrom<IJobExecutionStatusEvent>(received);
        Assert.Same(jobId, statusEvent.JobId);
        Assert.Equal("job", statusEvent.JobName);
        Assert.Equal(JobStatus.Running, statusEvent.OldStatus);
        Assert.Equal(JobStatus.Failing, statusEvent.NewStatus);
        Assert.Same(cause, statusEvent.Exception);
    }

    [Fact]
    public void TestSingleName()
    {
        Configuration configuration = Configuration.FromMap(
            new Dictionary<string, string> { ["execution.job-status-changed-listeners"] = FactoryName });

        Assert.IsType<TestListener>(Assert.Single(CreateListeners(configuration)));
    }

    [Fact]
    public void TestUnknownFactory()
    {
        var configuration = new Configuration();
        configuration.Set(DeploymentOptions.JobStatusChangedListeners, [FactoryName, "Example.Missing"]);

        var e = Assert.Throws<FlinkException>(() => CreateListeners(configuration));
        Assert.StartsWith(
            "Could not instantiate class 'Example.Missing' of type "
                + "'FlinkNet.Core.Execution.IJobStatusChangedListenerFactory'.",
            e.Message);
    }

    private static IList<IJobStatusChangedListener> CreateListeners(Configuration configuration) =>
        JobStatusChangedListenerUtils.CreateJobStatusChangedListeners(configuration, TaskScheduler.Default);

    private sealed class TestFactory : IJobStatusChangedListenerFactory
    {
        public IJobStatusChangedListener CreateListener(IJobStatusChangedListenerFactory.IContext context) =>
            new TestListener(
                context.GetConfiguration().GetString("test.address", null), context.GetIOExecutor());
    }

    private sealed class TestListener(string? address, TaskScheduler executor) : IJobStatusChangedListener
    {
        public Task<(string? Address, TaskScheduler Scheduler, IJobStatusChangedEvent Event)>? Received
        {
            get;
            private set;
        }

        public void OnEvent(IJobStatusChangedEvent jobEvent) =>
            Received = Task.Factory.StartNew(
                () => (address, TaskScheduler.Current, jobEvent),
                CancellationToken.None,
                TaskCreationOptions.None,
                executor);
    }
}
