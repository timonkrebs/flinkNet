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
using FlinkNet.Runtime.Rpc;
using FlinkNet.Runtime.Rpc.Local;
using FlinkNet.Tests.TestUtils;
using Xunit;

namespace FlinkNet.Tests.Runtime.Rpc.Local;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>Tests for the <see cref="LocalRpcSystem"/> and the settings of its services.</summary>
public class LocalRpcSystemTest
{
    [Fact]
    public async Task TheNameOfAServiceIsPartOfItsAddressesAndThreads()
    {
        using IRpcSystem rpcSystem = IRpcSystem.Load();
        await using IRpcService rpcService = rpcSystem.LocalServiceBuilder(new Configuration())
            .WithComponentName("jobmanager")
            .CreateAndStart();
        await using var endpoint = new TestingRpcEndpoint(rpcService, "dispatcher");
        endpoint.Start();

        Assert.Equal("rpc://jobmanager/dispatcher", endpoint.Address);
        Assert.Equal("localhost", endpoint.Hostname);
        Assert.Matches(
            "^jobmanager-rpc-[0-9]+$", await endpoint.Call(() => Thread.CurrentThread.Name).OrTimeout());
    }

    [Fact]
    public async Task TheNumberOfThreadsCanBeSet()
    {
        int processors = Environment.ProcessorCount;

        await AssertThreads(3, new IRpcSystem.ForkJoinExecutorConfiguration(0.001, 3, 5));
        await AssertThreads(2, new IRpcSystem.ForkJoinExecutorConfiguration(1000, 1, 2));
        await AssertThreads(
            processors + 1,
            new IRpcSystem.ForkJoinExecutorConfiguration(1 + (0.5 / processors), 1, int.MaxValue));
        await AssertFixedThreads(2, new IRpcSystem.FixedThreadPoolExecutorConfiguration(1, 2, 5));
        await AssertFixedThreads(
            3 * processors, new IRpcSystem.FixedThreadPoolExecutorConfiguration(1, int.MaxValue, 5));

        Task AssertThreads(int expected, IRpcSystem.ForkJoinExecutorConfiguration configuration) =>
            AssertNumberOfThreads(expected, builder => builder.WithExecutorConfiguration(configuration));

        Task AssertFixedThreads(
            int expected, IRpcSystem.FixedThreadPoolExecutorConfiguration configuration) =>
            AssertNumberOfThreads(expected, builder => builder.WithExecutorConfiguration(configuration));
    }

    [Fact]
    public async Task TheConfigurationDeterminesTheNumberOfThreads()
    {
        var configuration = new Configuration();
        configuration.Set(RpcOptions.ForkJoinExecutorParallelismFactor, 0.001);
        configuration.Set(RpcOptions.ForkJoinExecutorParallelismMin, 1);
        await AssertNumberOfThreads(1, builder => builder, configuration);

        configuration.Set(RpcOptions.ForkJoinExecutorParallelismMin, 4);
        await AssertNumberOfThreads(4, builder => builder, configuration);

        configuration.Set(RpcOptions.ForkJoinExecutorParallelismMax, 2);
        await AssertNumberOfThreads(2, builder => builder, configuration);

        configuration.Set(RpcOptions.ForkJoinExecutorParallelismMax, 0);
        var exception = Assert.Throws<ArgumentException>(
            () => IRpcSystem.Load().LocalServiceBuilder(configuration).CreateAndStart());
        Assert.Equal(
            "An rpc service needs at least one thread, but the configuration allows 0.", exception.Message);
    }

    [Theory]
    [InlineData(1, ThreadPriority.Lowest)]
    [InlineData(4, ThreadPriority.BelowNormal)]
    [InlineData(5, ThreadPriority.Normal)]
    [InlineData(6, ThreadPriority.Normal)]
    [InlineData(7, ThreadPriority.AboveNormal)]
    [InlineData(10, ThreadPriority.Highest)]
    public async Task ThePriorityOfTheThreadsCanBeSet(int priority, ThreadPriority expected)
    {
        await using IRpcService rpcService = IRpcSystem.Load().LocalServiceBuilder(new Configuration())
            .WithExecutorConfiguration(new IRpcSystem.FixedThreadPoolExecutorConfiguration(1, 1, priority))
            .CreateAndStart();

        Assert.Equal(expected, await GetPriority(rpcService));
    }

    [Fact]
    public async Task TheLastExecutorConfigurationIsUsed()
    {
        await using IRpcService rpcService = IRpcSystem.Load().LocalServiceBuilder(new Configuration())
            .WithExecutorConfiguration(new IRpcSystem.FixedThreadPoolExecutorConfiguration(1, 1, 10))
            .WithExecutorConfiguration(new IRpcSystem.ForkJoinExecutorConfiguration(1, 1, 1))
            .CreateAndStart();

        Assert.Equal(ThreadPriority.Normal, await GetPriority(rpcService));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(11)]
    public void OtherPrioritiesAreInvalid(int priority)
    {
        var exception = Assert.Throws<ArgumentException>(
            () => new IRpcSystem.FixedThreadPoolExecutorConfiguration(1, 1, priority));

        Assert.Equal(
            $"The thread priority must be within (1, 10) but it was {priority}.", exception.Message);
    }

    /// <summary>Endpoints share the threads. One that has a lot to do does not keep the others
    /// waiting.</summary>
    [Theory]
    [InlineData(0, "abababab")]
    [InlineData(1, "abababab")]
    [InlineData(3, "aaabbbab")]
    [InlineData(100, "aaaabbbb")]
    public async Task EndpointsTakeTurns(int throughput, string expected)
    {
        var configuration = new Configuration();
        configuration.Set(RpcOptions.DispatcherThroughput, throughput);
        await using IRpcService rpcService = IRpcSystem.Load().LocalServiceBuilder(configuration)
            .WithExecutorConfiguration(new IRpcSystem.ForkJoinExecutorConfiguration(1, 1, 1))
            .CreateAndStart();
        var log = new List<char>();
        using var unblock = new ManualResetEventSlim();
        TestingRpcEndpoint[] endpoints = [new(rpcService), new(rpcService)];
        foreach (TestingRpcEndpoint endpoint in endpoints)
        {
            endpoint.Start();
            await endpoint.Flush().OrTimeout();
        }

        // The only thread executes this when it has finished with the endpoints
        await rpcService.ScheduledExecutor.Schedule(() => { }, TimeSpan.Zero).Completion.OrTimeout();
        rpcService.ScheduledExecutor.Execute(unblock.WaitOrTimeout);
        for (int i = 0; i < 4; i++)
        {
            endpoints[0].RunAsync(() => log.Add('a'));
            endpoints[1].RunAsync(() => log.Add('b'));
        }
        Task flushed = Task.WhenAll(endpoints.Select(endpoint => endpoint.Flush()));
        unblock.Set();
        await flushed.OrTimeout();

        Assert.Equal(expected, string.Concat(log));
    }

    [Fact]
    public void ArgumentsAreChecked()
    {
        IRpcSystem rpcSystem = IRpcSystem.Load();

        Assert.Throws<ArgumentNullException>(() => IRpcSystem.Load(null!));
        Assert.Throws<ArgumentNullException>(() => rpcSystem.LocalServiceBuilder(null!));
        Assert.Throws<ArgumentNullException>(
            () => rpcSystem.LocalServiceBuilder(new Configuration()).WithComponentName(null!));
    }

    private static Task<ThreadPriority> GetPriority(IRpcService rpcService) =>
        rpcService.ScheduledExecutor.Schedule(() => Thread.CurrentThread.Priority, TimeSpan.Zero)
            .Completion.OrTimeout();

    /// <summary>Checks how many actions a service executes at the same time.</summary>
    private static async Task AssertNumberOfThreads(
        int expected,
        Func<IRpcSystem.IRpcServiceBuilder, IRpcSystem.IRpcServiceBuilder> configure,
        Configuration? configuration = null)
    {
        await using IRpcService rpcService = configure(
            IRpcSystem.Load().LocalServiceBuilder(configuration ?? new Configuration())).CreateAndStart();
        using var unblock = new ManualResetEventSlim();
        int running = 0;
        using var allAreRunning = new ManualResetEventSlim();
        var actions = new List<Task>();
        for (int i = 0; i < expected + 10; i++)
        {
            actions.Add(
                rpcService.ScheduledExecutor.Schedule(
                    () =>
                    {
                        if (Interlocked.Increment(ref running) == expected)
                        {
                            allAreRunning.Set();
                        }
                        unblock.WaitOrTimeout();
                    },
                    TimeSpan.Zero).Completion);
        }

        allAreRunning.WaitOrTimeout();
        await Task.Delay(20);
        Assert.Equal(expected, Volatile.Read(ref running));
        unblock.Set();
        await Task.WhenAll(actions).OrTimeout();
    }
}
