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

using System.Diagnostics;
using FlinkNet.Runtime.Rpc;
using FlinkNet.Runtime.Rpc.Exceptions;
using FlinkNet.Runtime.Rpc.Local;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Tests.TestUtils.Logging;
using FlinkNet.Util.Concurrent;
using Microsoft.Extensions.Logging;
using Xunit;

namespace FlinkNet.Tests.Runtime.Rpc.Local;

/// <summary>Tests for the <see cref="LocalRpcService"/>. Port of Java's PekkoRpcServiceTest and
/// PekkoRpcActorHandshakeTest.</summary>
public class LocalRpcServiceTest(RpcServiceFixture fixture) : IClassFixture<RpcServiceFixture>
{
    private readonly IRpcService _rpcService = fixture.RpcService;

    [Fact]
    public async Task TestScheduleRunnable()
    {
        bool isTriggered = false;
        var delay = TimeSpan.FromMilliseconds(100);
        long start = Stopwatch.GetTimestamp();

        IScheduledFuture scheduledFuture =
            _rpcService.ScheduledExecutor.Schedule(() => isTriggered = true, delay);

        await scheduledFuture.Completion.OrTimeout();

        Assert.True(isTriggered);
        Assert.True(Stopwatch.GetElapsedTime(start) >= delay, "call was not properly delayed");
    }

    /// <summary>Tests that the <see cref="LocalRpcService"/> can execute actions.</summary>
    [Fact]
    public async Task TestExecuteRunnable()
    {
        var latch = new TaskCompletionSource();

        _rpcService.ScheduledExecutor.Execute(latch.SetResult);

        await latch.Task.OrTimeout();
    }

    [Fact]
    public void TestGetAddress()
    {
        Assert.Equal("", _rpcService.Address);
        Assert.Equal("localhost", RpcUtils.GetHostname(_rpcService));
    }

    [Fact]
    public void TestGetPort() => Assert.Equal(-1, _rpcService.Port);

    /// <summary>Tests a simple scheduled function being executed by the RPC services scheduled
    /// executor.</summary>
    [Fact]
    public async Task TestScheduledExecutorServiceSimpleSchedule()
    {
        IScheduledFuture<int> future =
            _rpcService.ScheduledExecutor.Schedule(() => 42, TimeSpan.FromMilliseconds(10));

        Assert.Equal(42, await future.Completion.OrTimeout());
        Assert.False(future.Cancel());
    }

    /// <summary>Tests that the RPC service's scheduled executor can execute actions at a fixed
    /// rate.</summary>
    [Fact]
    public Task TestScheduledExecutorServicePeriodicSchedule() =>
        TestPeriodicSchedule(_rpcService.ScheduledExecutor.ScheduleAtFixedRate);

    /// <summary>Tests that the RPC service's scheduled executor can execute actions with a fixed
    /// delay.</summary>
    [Fact]
    public Task TestScheduledExecutorServiceWithFixedDelaySchedule() =>
        TestPeriodicSchedule(_rpcService.ScheduledExecutor.ScheduleWithFixedDelay);

    private static async Task TestPeriodicSchedule(
        Func<Action, TimeSpan, TimeSpan, IScheduledFuture> schedule)
    {
        const int tries = 4;
        var delay = TimeSpan.FromMilliseconds(10);
        using var countDownLatch = new CountdownEvent(tries);
        var done = new TaskCompletionSource();

        long start = Stopwatch.GetTimestamp();

        IScheduledFuture future = schedule(
            () =>
            {
                if (countDownLatch.CurrentCount > 0 && countDownLatch.Signal())
                {
                    done.SetResult();
                }
            },
            delay,
            delay);

        Assert.False(future.Completion.IsCompleted);

        await done.Task.OrTimeout();

        // the future should not complete since we have a periodic task
        Assert.False(future.Completion.IsCompleted);

        // the processing should have taken at least delay times the number of count downs.
        Assert.True(Stopwatch.GetElapsedTime(start) >= tries * delay);

        Assert.True(future.Cancel());
        await Assert.ThrowsAsync<TaskCanceledException>(() => future.Completion);
    }

    /// <summary>Tests that canceling the returned future will stop the execution of the scheduled
    /// action.</summary>
    [Fact]
    public async Task TestScheduledExecutorServiceCancelWithFixedDelay()
    {
        var delay = TimeSpan.FromMilliseconds(10);

        var futureTask = new TaskCompletionSource();
        using var latch = new ManualResetEventSlim();
        var shouldNotBeTriggeredLatch = new TaskCompletionSource();

        IScheduledFuture future = _rpcService.ScheduledExecutor.ScheduleWithFixedDelay(
            () =>
            {
                if (futureTask.TrySetResult())
                {
                    // first run
                    latch.WaitOrTimeout();
                }
                else
                {
                    shouldNotBeTriggeredLatch.SetResult();
                }
            },
            delay,
            delay);

        // wait until we're in the action
        await futureTask.Task.OrTimeout();

        // cancel the scheduled future
        Assert.True(future.Cancel());

        latch.Set();

        await Assert.ThrowsAsync<TimeoutException>(() => shouldNotBeTriggeredLatch.Task.WaitAsync(5 * delay));
    }

    /// <summary>Tests that the <see cref="LocalRpcService"/> terminates all its RpcEndpoints when shutting
    /// down.</summary>
    [Fact]
    public async Task TestRpcServiceShutDownWithRpcEndpoints()
    {
        IRpcService rpcService = StartRpcService();
        (List<TaskCompletionSource> onStopFutures, Task terminationFuture) =
            await StartStopNCountingAsynchronousOnStopEndpoints(rpcService, 5);

        foreach (TaskCompletionSource onStopFuture in onStopFutures)
        {
            Assert.False(terminationFuture.IsCompleted);
            onStopFuture.SetResult();
        }

        await terminationFuture.OrTimeout();
    }

    /// <summary>
    /// Tests that <see cref="LocalRpcService"/> terminates all its RpcEndpoints if one of the RpcEndpoints
    /// fails while stopping.
    /// </summary>
    [Fact]
    public async Task TestRpcServiceShutDownWithFailingRpcEndpoints()
    {
        IRpcService rpcService = StartRpcService();
        (List<TaskCompletionSource> onStopFutures, Task terminationFuture) =
            await StartStopNCountingAsynchronousOnStopEndpoints(rpcService, 5);

        foreach (TaskCompletionSource onStopFuture in onStopFutures.SkipLast(1))
        {
            onStopFuture.SetResult();
        }

        onStopFutures[^1].SetException(
            new LocalRpcServerTest.OnStopException("onStop exception occurred."));

        await Assert.ThrowsAsync<LocalRpcServerTest.OnStopException>(() => terminationFuture.OrTimeout());
    }

    [Fact]
    public async Task FailsRpcResultImmediatelyIfEndpointIsStopped()
    {
        var endpoint = new LocalRpcServerTest.DummyRpcEndpoint(_rpcService);
        endpoint.Start();
        LocalRpcServerTest.IDummyRpcGateway gateway =
            await _rpcService.Connect<LocalRpcServerTest.IDummyRpcGateway>(endpoint.Address);

        await endpoint.CloseAsync().OrTimeout();

        await Assert.ThrowsAsync<RecipientUnreachableException>(() => gateway.Foobar().OrTimeout());
    }

    /// <summary>Tests that we receive a HandshakeException when connecting to a rpc endpoint which does not
    /// support the requested rpc gateway.</summary>
    [Fact]
    public async Task TestWrongGatewayEndpointConnection()
    {
        await using var rpcEndpoint = new LocalRpcServerTest.DummyRpcEndpoint(_rpcService);
        rpcEndpoint.Start();

        Task<IWrongRpcGateway> futureGateway = _rpcService.Connect<IWrongRpcGateway>(rpcEndpoint.Address);

        var exception = await Assert.ThrowsAsync<HandshakeException>(() => futureGateway);
        Assert.Equal(
            $"The rpc endpoint does not support the gateway {nameof(IWrongRpcGateway)}.", exception.Message);
    }

    // ------------------------------------------------------------------------
    //  Names and addresses
    // ------------------------------------------------------------------------

    [Theory]
    [InlineData("a")]
    [InlineData("jobmanager_1")]
    [InlineData("A-1_2.3*$+:@&=,!~';")]
    [InlineData("a%20b")]
    public async Task ANameCanContainTheCharactersOfAnAddress(string name)
    {
        IRpcService rpcService = StartRpcService();
        var endpoint = new TestingRpcEndpoint(rpcService, name);
        Assert.Equal("rpc://flink/" + name, endpoint.Address);
        Assert.Equal(
            endpoint.Address, (await rpcService.Connect<IRpcGateway>(endpoint.Address).OrTimeout()).Address);
        await rpcService.CloseAsync().OrTimeout();
    }

    [Theory]
    [InlineData("")]
    [InlineData("$a")]
    [InlineData("a b")]
    [InlineData("a/b")]
    [InlineData("a?b")]
    [InlineData("a%2")]
    [InlineData("\u00e4")]
    [InlineData("a\n")]
    public void OtherNamesAreInvalid(string name)
    {
        var exception = Assert.Throws<RpcRuntimeException>(() => new TestingRpcEndpoint(_rpcService, name));

        Assert.Equal($"Could not create the LocalRpcServer for {name}.", exception.Message);
        Assert.Equal(
            $"The name [{name}] is invalid. It must not be empty or start with $, and can only contain ASCII "
            + "letters, digits and these special characters: -_.*$+:@&=,!~';",
            Assert.IsType<ArgumentException>(exception.InnerException).Message);
    }

    [Fact]
    public async Task ANameCanOnlyBeUsedOnceAtATime()
    {
        await using var endpoint = new TestingRpcEndpoint(_rpcService, "unique");

        var exception = Assert.Throws<RpcRuntimeException>(
            () => new TestingRpcEndpoint(_rpcService, "unique"));

        Assert.Equal("Could not create the LocalRpcServer for unique.", exception.Message);
        Assert.Equal(
            "The name [unique] is not unique!",
            Assert.IsType<ArgumentException>(exception.InnerException).Message);
    }

    [Fact]
    public async Task AnAsteriskInAnAddressStandsForAnyCharacters()
    {
        await using var endpoint = new TestingRpcEndpoint(
            _rpcService, RpcServiceUtils.CreateRandomName("wild.card"));
        string prefix = endpoint.Address[..^endpoint.EndpointId.Length];

        foreach (string name in new[]
                 {
                     RpcServiceUtils.CreateWildcardName("wild.card"), "wild.*", "*ild.card_*", "wild.card_**",
                     "w*.*_*", endpoint.EndpointId + "*",
                 })
        {
            IRpcGateway gateway = await _rpcService.Connect<IRpcGateway>(prefix + name).OrTimeout();
            Assert.Equal(endpoint.Address, gateway.Address);
        }
        foreach (string address in new[]
                 {
                     prefix + "wild_*", prefix + "ild.card*", prefix + "*wild", prefix + "WILD*",
                     prefix + "wild?*", "rpc://other/wild.*", "*", "",
                 })
        {
            var exception = await Assert.ThrowsAsync<RpcConnectionException>(
                () => _rpcService.Connect<IRpcGateway>(address).OrTimeout());
            Assert.Equal($"Could not connect to rpc endpoint under address {address}.", exception.Message);
        }
    }

    // ------------------------------------------------------------------------
    //  Closing a service
    // ------------------------------------------------------------------------

    [Fact]
    public async Task AClosedServiceDoesNothingAnyMore()
    {
        IRpcService rpcService = StartRpcService();
        var endpoint = new TestingRpcEndpoint(rpcService);
        string address = endpoint.Address;
        await rpcService.CloseAsync().OrTimeout();

        Assert.True(endpoint.TerminationFuture.IsCompletedSuccessfully);
        var exception = Assert.Throws<InvalidOperationException>(() => new TestingRpcEndpoint(rpcService));
        Assert.Equal("RpcService is stopped", exception.Message);
        exception = await Assert.ThrowsAsync<InvalidOperationException>(
            () => rpcService.Connect<IRpcGateway>(address));
        Assert.Equal("RpcService is stopped", exception.Message);

        // These have no effect
        endpoint.Start();
        await endpoint.CloseAsync().OrTimeout();
    }

    /// <summary>In Java, this call never ends.</summary>
    [Fact]
    public async Task OpenCallsFailWhenTheServiceCloses()
    {
        IRpcService rpcService = StartRpcService();
        var endpoint = new TestingRpcEndpoint(rpcService, "open");
        endpoint.Start();

        Task<int> call = OpenCall(endpoint);
        await rpcService.CloseAsync().OrTimeout();

        var exception = await Assert.ThrowsAsync<RecipientUnreachableException>(() => call.OrTimeout());
        Assert.StartsWith("Could not send message [CallAsync(", exception.Message);
        Assert.Contains("to recipient [rpc://flink/open]", exception.Message);
        Assert.Contains(nameof(OpenCall), exception.StackTrace);

        static Task<int> OpenCall(TestingRpcEndpoint endpoint) =>
            endpoint.Call(() => new TaskCompletionSource<int>().Task);
    }

    /// <summary>In Java, the service does not wait for the remaining endpoints.</summary>
    [Fact]
    public async Task AFailingEndpointDoesNotKeepOthersFromStopping()
    {
        IRpcService rpcService = StartRpcService();
        var stopping = new TaskCompletionSource();
        var errors = new[] { new IOException("first"), new IOException("second") };
        List<TestingRpcEndpoint> endpoints = Enumerable.Range(0, 3)
            .Select(_ => new TestingRpcEndpoint(rpcService))
            .ToList();
        endpoints[0].OnStopFunction = () => Task.FromException(errors[0]);
        endpoints[1].OnStopFunction = () => stopping.Task;
        endpoints[2].OnStopFunction = () => Task.FromException(errors[1]);
        endpoints.ForEach(endpoint => endpoint.Start());

        Task closed = rpcService.CloseAsync();
        await Assert.ThrowsAsync<IOException>(() => endpoints[0].TerminationFuture.OrTimeout());
        await Assert.ThrowsAsync<IOException>(() => endpoints[2].TerminationFuture.OrTimeout());
        Assert.NotSame(closed, await Task.WhenAny(closed, Task.Delay(30)));
        await endpoints[1].Flush().OrTimeout();

        stopping.SetResult();

        await Assert.ThrowsAsync<IOException>(() => closed.OrTimeout());
        Assert.Equal(errors, closed.Exception!.InnerExceptions.OrderBy(exception => exception.Message));
        Assert.True(endpoints[1].TerminationFuture.IsCompletedSuccessfully);
    }

    /// <summary>In Java, the service does not wait for such an endpoint.</summary>
    [Fact]
    public async Task ClosingWaitsForEndpointsThatAreAlreadyStopping()
    {
        IRpcService rpcService = StartRpcService();
        var stopping = new TaskCompletionSource();
        var endpoint = new TestingRpcEndpoint(rpcService) { OnStopFunction = () => stopping.Task };
        endpoint.Start();

        Task terminated = endpoint.CloseAsync();
        await endpoint.Flush().OrTimeout();
        Task closed = rpcService.CloseAsync();
        Assert.NotSame(closed, await Task.WhenAny(closed, Task.Delay(30)));
        stopping.SetResult();

        await closed.OrTimeout();
        Assert.True(terminated.IsCompletedSuccessfully);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ClosingReportsTheErrorOfAnEndpointUnlessItHasBeenClosed(bool closeEndpoint)
    {
        IRpcService rpcService = StartRpcService();
        var error = new InvalidOperationException("cannot start");
        var endpoint = new TestingRpcEndpoint(rpcService, "failing") { OnStartAction = () => throw error };
        endpoint.Start();
        await Assert.ThrowsAsync<RpcException>(() => endpoint.TerminationFuture.OrTimeout());
        if (closeEndpoint)
        {
            await Assert.ThrowsAsync<RpcException>(() => endpoint.CloseAsync().OrTimeout());
        }

        // The name can be used again nevertheless
        await using var next = new TestingRpcEndpoint(rpcService, "failing");

        Task closed = rpcService.CloseAsync();
        if (closeEndpoint)
        {
            await closed.OrTimeout();
        }
        else
        {
            var exception = await Assert.ThrowsAsync<RpcException>(() => closed.OrTimeout());
            Assert.Equal("Could not start RpcEndpoint failing.", exception.Message);
            Assert.Same(error, exception.InnerException);
        }
    }

    [Fact]
    public async Task ClosingEndsTheThreads()
    {
        IRpcService rpcService = StartRpcService();
        var endpoint = new TestingRpcEndpoint(rpcService);
        endpoint.Start();
        Thread thread = await endpoint.Call(() => Thread.CurrentThread).OrTimeout();

        await rpcService.CloseAsync().OrTimeout();

        Assert.True(thread.Join(TimeSpan.FromSeconds(60)));
    }

    [Fact]
    public async Task AServiceOnlyStopsItsOwnEndpoints()
    {
        IRpcService other = StartRpcService();
        await using var endpoint = new ServerEndpoint(_rpcService);
        endpoint.Start();
        using var loggerAuditing = new LoggerAuditing(typeof(LocalRpcService), LogLevel.Debug);

        other.StopServer(endpoint.Server);
        await endpoint.Flush().OrTimeout();
        Assert.Contains(
            $"RPC endpoint {endpoint.Address} already stopped or from different RPC service",
            loggerAuditing.Messages);
        await other.CloseAsync().OrTimeout();
        await endpoint.Flush().OrTimeout();
    }

    private static async Task<(List<TaskCompletionSource> OnStopFutures, Task TerminationFuture)>
        StartStopNCountingAsynchronousOnStopEndpoints(IRpcService rpcService, int numberEndpoints)
    {
        var onStopFutures = new List<TaskCompletionSource>();
        var onStopCalls = new List<Task>();

        for (int i = 0; i < numberEndpoints; i++)
        {
            var onStopFuture = new TaskCompletionSource();
            var endpoint = new CountingAsynchronousOnStopEndpoint(rpcService, onStopFuture.Task);
            endpoint.Start();
            onStopFutures.Add(onStopFuture);
            onStopCalls.Add(endpoint.OnStopCalled);
        }

        Task terminationFuture = rpcService.CloseAsync();
        Assert.Same(terminationFuture, rpcService.CloseAsync());

        await Task.WhenAll(onStopCalls).OrTimeout();

        Assert.False(terminationFuture.IsCompleted);
        return (onStopFutures, terminationFuture);
    }

    private static IRpcService StartRpcService() => new RpcServiceFixture().RpcService;

    private class CountingAsynchronousOnStopEndpoint(IRpcService rpcService, Task onStopFuture)
        : LocalRpcServerTest.AsynchronousOnStopEndpoint(rpcService, onStopFuture)
    {
        private readonly TaskCompletionSource _onStopCalled = new();

        public Task OnStopCalled => _onStopCalled.Task;

        protected override Task OnStop()
        {
            _onStopCalled.SetResult();
            return base.OnStop();
        }
    }

    private class ServerEndpoint(IRpcService rpcService) : TestingRpcEndpoint(rpcService)
    {
        public IRpcServer Server => RpcServer;
    }

    private interface IWrongRpcGateway : IRpcGateway
    {
        Task<bool> Barfoo();

        void Tell(string message);
    }
}
