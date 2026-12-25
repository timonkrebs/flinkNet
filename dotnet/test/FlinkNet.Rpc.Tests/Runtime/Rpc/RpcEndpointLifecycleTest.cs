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
using FlinkNet.Runtime.Concurrent;
using FlinkNet.Runtime.Rpc;
using FlinkNet.Runtime.Rpc.Exceptions;
using FlinkNet.Runtime.Rpc.Local;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Tests.TestUtils.Logging;
using FlinkNet.Util;
using FlinkNet.Util.Concurrent;
using Microsoft.Extensions.Logging;
using Xunit;

namespace FlinkNet.Tests.Runtime.Rpc;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>Tests for starting and stopping an <see cref="RpcEndpoint"/>, and for its resources.</summary>
public class RpcEndpointLifecycleTest(RpcServiceFixture fixture) : IClassFixture<RpcServiceFixture>
{
    private readonly IRpcService _rpcService = fixture.RpcService;

    [Fact]
    public async Task AStoppedEndpointCanBeStartedAgain()
    {
        int starts = 0;
        await using var endpoint = new TestingRpcEndpoint(_rpcService);
        endpoint.OnStartAction = () => starts++;

        for (int i = 1; i <= 2; i++)
        {
            endpoint.Start();
            Assert.True(await endpoint.Call(() => endpoint.IsRunning).OrTimeout());
            Assert.Equal(i, starts);

            endpoint.Start(); // has no effect
            endpoint.Stop();
            endpoint.Stop();
            await Assert.ThrowsAsync<EndpointNotStartedException>(() => endpoint.Flush().OrTimeout());
        }
        Assert.Equal(2, starts);
        Assert.False(endpoint.TerminationFuture.IsCompleted);
    }

    /// <summary>In Java, this ends the whole service.</summary>
    [Fact]
    public async Task AnEndpointThatIsTerminatingCannotBeStartedOrStopped()
    {
        var stopping = new TaskCompletionSource();
        var endpoint = new TestingRpcEndpoint(_rpcService) { OnStopFunction = () => stopping.Task };
        endpoint.Start();
        using var loggerAuditing = new LoggerAuditing(typeof(LocalRpcServer), LogLevel.Warning);

        Task terminated = endpoint.CloseAsync();
        endpoint.Start();
        endpoint.Stop();
        Assert.False(await endpoint.Call(() => endpoint.IsRunning).OrTimeout());

        string message = $"The rpc endpoint {endpoint.EndpointId} is currently in state Terminating and "
            + "cannot go into state ";
        Assert.Equal(
            [message + "Started.", message + "Stopped."],
            loggerAuditing.Messages.Where(other => other.Contains(endpoint.EndpointId)));

        stopping.SetResult();
        await terminated.OrTimeout();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AnErrorInOnStopTerminatesTheEndpoint(bool noTask)
    {
        var error = new IOException("cannot stop");
        var endpoint = new TestingRpcEndpoint(_rpcService, "failing-stop")
        {
            OnStopFunction = () => noTask ? null! : throw error,
        };
        endpoint.Start();

        var exception = await Assert.ThrowsAsync<RpcException>(() => endpoint.CloseAsync().OrTimeout());

        Assert.Equal("Failure while stopping RpcEndpoint failing-stop.", exception.Message);
        if (noTask)
        {
            Assert.Equal(
                $"{typeof(TestingRpcEndpoint)}.OnStop returned null.",
                Assert.IsType<InvalidOperationException>(exception.InnerException).Message);
        }
        else
        {
            Assert.Same(error, exception.InnerException);
        }
    }

    [Fact]
    public async Task ACancelledOnStopIsAnError()
    {
        var endpoint = new TestingRpcEndpoint(_rpcService)
        {
            OnStopFunction = () => Task.FromCanceled(new CancellationToken(true)),
        };
        endpoint.Start();

        await Assert.ThrowsAsync<TaskCanceledException>(() => endpoint.CloseAsync().OrTimeout());
    }

    [Fact]
    public async Task TheTerminationReportsAllExceptionsOfOnStop()
    {
        var errors = new Exception[] { new IOException("first"), new InvalidOperationException("second") };
        var endpoint = new TestingRpcEndpoint(_rpcService)
        {
            OnStopFunction = () => Task.WhenAll(errors.Select(Task.FromException)),
        };
        endpoint.Start();

        Task terminated = endpoint.CloseAsync();

        await Assert.ThrowsAsync<IOException>(() => terminated.OrTimeout());
        Assert.Equal(errors, terminated.Exception!.InnerExceptions);
    }

    /// <summary>The endpoint notices it, although it has just executed as many messages as it may at a
    /// time.</summary>
    [Fact]
    public async Task AnEndpointCanCompleteItsOwnOnStop()
    {
        var configuration = new Configuration();
        configuration.Set(RpcOptions.DispatcherThroughput, 1);
        await using IRpcService rpcService =
            IRpcSystem.Load().LocalServiceBuilder(configuration).CreateAndStart();
        var stopping = new TaskCompletionSource();
        var endpoint = new TestingRpcEndpoint(rpcService) { OnStopFunction = () => stopping.Task };
        endpoint.Start();

        Task terminated = endpoint.CloseAsync();
        endpoint.RunAsync(stopping.SetResult);

        await terminated.OrTimeout();
    }

    // ------------------------------------------------------------------------
    //  Resources
    // ------------------------------------------------------------------------

    [Fact]
    public async Task ResourcesAreClosedBeforeOnStop()
    {
        var log = new List<string>();
        var endpoint = new TestingRpcEndpoint(_rpcService)
        {
            OnStopFunction = () =>
            {
                log.Add("OnStop");
                return Task.CompletedTask;
            },
        };
        endpoint.Start();
        var unregistered = new Resource(() => log.Add("unregistered"));
        endpoint.RegisterResource(new Resource(() => log.Add("first")));
        endpoint.RegisterResource(new Resource(() => throw new IOException("cannot be closed")));
        endpoint.RegisterResource(unregistered);
        endpoint.RegisterResource(new Resource(() => log.Add("last")));

        Assert.True(endpoint.UnregisterResource(unregistered));
        Assert.False(endpoint.UnregisterResource(unregistered));
        Assert.False(endpoint.ValidateResourceClosed());
        await endpoint.CloseAsync().OrTimeout();

        Assert.True(endpoint.ValidateResourceClosed());
        Assert.Equal(["last", "first", "OnStop"], log);
    }

    /// <summary>In Java, they stay open.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ResourcesAreAlsoClosedIfTheEndpointHasNeverRun(bool start)
    {
        int closed = 0;
        var endpoint = new TestingRpcEndpoint(_rpcService)
        {
            OnStartAction = () => throw new InvalidOperationException("cannot start"),
            OnStopFunction = () => throw new InvalidOperationException("is not called"),
        };
        endpoint.RegisterResource(new Resource(() => closed++));

        if (start)
        {
            endpoint.Start();
            await Assert.ThrowsAsync<RpcException>(() => endpoint.CloseAsync().OrTimeout());
        }
        else
        {
            await endpoint.CloseAsync().OrTimeout();
        }

        Assert.Equal(1, closed);
        Assert.True(endpoint.ValidateResourceClosed());
    }

    [Fact]
    public async Task AResourceIsClosedAtOnceIfTheEndpointHasTerminated()
    {
        int closed = 0;
        var endpoint = new TestingRpcEndpoint(_rpcService);
        await endpoint.CloseAsync().OrTimeout();

        var exception = Assert.Throws<FlinkRuntimeException>(
            () => endpoint.RegisterResource(new Resource(() => closed++)));

        Assert.Equal("Registry closeable resource the resource fail", exception.Message);
        Assert.IsType<IOException>(exception.InnerException);
        Assert.Equal(1, closed);
    }

    [Fact]
    public async Task TheServiceCanBeClosedWhileAnEndpointIsCreated()
    {
        var rpcService = new ImpatientRpcService();

        var exception = Assert.Throws<FlinkRuntimeException>(() => new TestingRpcEndpoint(rpcService));

        Assert.IsType<IOException>(exception.InnerException);
        await rpcService.CloseAsync().OrTimeout();
    }

    // ------------------------------------------------------------------------
    //  Main thread executor
    // ------------------------------------------------------------------------

    /// <summary>In Java, whoever waits for these actions waits forever.</summary>
    [Fact]
    public async Task ScheduledActionsAreCancelledWhenTheEndpointTerminates()
    {
        var stopping = new TaskCompletionSource();
        var endpoint = new TestingRpcEndpoint(_rpcService) { OnStopFunction = () => stopping.Task };
        endpoint.Start();
        bool isExecuted = false;
        Task scheduled = endpoint.MainThreadExecutor
            .Schedule(() => isExecuted = true, TimeSpan.FromHours(1)).Completion;
        Task<int> function = endpoint.MainThreadExecutor.Schedule(() => 1, TimeSpan.FromHours(1)).Completion;
        using var loggerAuditing = new LoggerAuditing(typeof(MainThreadExecutor), LogLevel.Warning);

        Task terminated = endpoint.CloseAsync();
        await Assert.ThrowsAsync<TaskCanceledException>(() => scheduled.OrTimeout());
        await Assert.ThrowsAsync<TaskCanceledException>(() => function.OrTimeout());

        // The endpoint still answers, but it does not schedule anything any more
        Task late = await endpoint.Call(
            () => endpoint.MainThreadExecutor.Schedule(() => isExecuted = true, TimeSpan.Zero).Completion)
            .ContinueWith(call => Task.FromResult(call)).Unwrap().OrTimeout();
        Assert.True(late.IsCanceled);
        Assert.Contains(
            loggerAuditing.Messages,
            message => message.StartsWith(
                "The scheduled executor service is shutdown and ignores the command "));

        stopping.SetResult();
        await terminated.OrTimeout();
        Assert.False(isExecuted);
    }

    [Fact]
    public async Task AnActionIsCancelledIfTheEndpointIsStoppedWhenItIsDue()
    {
        await using var endpoint = new TestingRpcEndpoint(_rpcService);

        Task scheduled = endpoint.MainThreadExecutor.Schedule(() => { }, TimeSpan.Zero).Completion;

        await Assert.ThrowsAsync<TaskCanceledException>(() => scheduled.OrTimeout());
    }

    [Fact]
    public async Task ScheduledActionsAreExecutedInOrder()
    {
        await using var endpoint = new TestingRpcEndpoint(_rpcService);
        endpoint.Start();
        var log = new List<(long EarliestDueTime, long LatestDueTime)>();
        var tasks = new List<Task>();

        foreach (int milliseconds in new[] { 30, 10, 20, 0, 10 })
        {
            var delay = TimeSpan.FromMilliseconds(milliseconds);
            long earliest = TimerThread.GetDueTime(delay);
            var latest = new TaskCompletionSource<long>();
            tasks.Add(
                endpoint.MainThreadExecutor.Schedule(
                    () =>
                    {
                        endpoint.ValidateRunsInMainThread();
                        log.Add((earliest, latest.Task.Result));
                    },
                    delay).Completion);
            latest.SetResult(TimerThread.GetDueTime(delay));
        }
        await Task.WhenAll(tasks).OrTimeout();

        // Usually, it is 0, 10, 10, 20, 30. On a slow machine, the due times can have another order
        Assert.Equal(5, log.Count);
        for (int i = 1; i < log.Count; i++)
        {
            Assert.All(log.Take(i), before => Assert.True(before.EarliestDueTime <= log[i].LatestDueTime));
        }
    }

    [Fact]
    public async Task ADelayedActionIsNotExecutedOnceTheEndpointHasStopped()
    {
        await using var endpoint = new TestingRpcEndpoint(_rpcService);
        var delay = TimeSpan.FromMilliseconds(20);
        bool isExecuted;
        IScheduledFuture dueLater;
        do
        {
            isExecuted = false;
            endpoint.Start();
            endpoint.ScheduleRunAsync(() => isExecuted = true, delay);
            endpoint.Stop();
            await Assert.ThrowsAsync<EndpointNotStartedException>(() => endpoint.Flush().OrTimeout());
            dueLater = _rpcService.ScheduledExecutor.Schedule(() => { }, delay);
            delay *= 2;
        }
        while (isExecuted); // the machine is so slow that the endpoint has been stopped too late

        await dueLater.Completion.OrTimeout();
        endpoint.Start();
        await endpoint.Flush().OrTimeout();

        Assert.False(isExecuted);
    }

    [Fact]
    public async Task ArgumentsAreChecked()
    {
        await using var endpoint = new TestingRpcEndpoint(_rpcService);

        Assert.Throws<ArgumentNullException>(() => endpoint.RunAsync(null!));
        Assert.Throws<ArgumentNullException>(() => endpoint.ScheduleRunAsync(null!, TimeSpan.Zero));
        Assert.Throws<ArgumentOutOfRangeException>(
            () => endpoint.ScheduleRunAsync(() => { }, TimeSpan.FromTicks(-1)));
        await Assert.ThrowsAsync<ArgumentNullException>(() => endpoint.Call((Func<int>)null!));
        await Assert.ThrowsAsync<ArgumentNullException>(() => endpoint.Call((Func<Task>)null!));
        await Assert.ThrowsAsync<ArgumentNullException>(() => endpoint.Call((Func<Task<int>>)null!));
        Assert.Throws<ArgumentNullException>(
            () => endpoint.MainThreadExecutor.Schedule(null!, TimeSpan.Zero));
        Assert.Throws<ArgumentNullException>(
            () => endpoint.MainThreadExecutor.Schedule<int>(null!, TimeSpan.Zero));
        Assert.Throws<NotSupportedException>(
            () => endpoint.MainThreadExecutor.ScheduleAtFixedRate(() => { }, default, TimeSpan.MaxValue));
        Assert.Throws<NotSupportedException>(
            () => endpoint.MainThreadExecutor.ScheduleWithFixedDelay(() => { }, default, TimeSpan.MaxValue));
    }

    // ------------------------------------------------------------------------
    //  Logging
    // ------------------------------------------------------------------------

    [Fact]
    public async Task TheLoggingContextAppliesToAllMessagesOfAnEndpoint()
    {
        using var loggerAuditing = new LoggerAuditing(typeof(LoggingEndpoint), LogLevel.Information);
        var signal = new TaskCompletionSource();
        var endpoint = new LoggingEndpoint(_rpcService, new Dictionary<string, string> { ["job"] = "42" });

        endpoint.Start();
        Task call = endpoint.Call(() => endpoint.LogAfter(signal.Task));
        endpoint.RunAsync(() => endpoint.LogMessage("action"));
        endpoint.RunAsync(signal.SetResult);
        await call.OrTimeout();
        await endpoint.CloseAsync().OrTimeout();
        endpoint.LogMessage("outside of the main thread");

        Assert.Equal(
            [
                new LogEvent(LogLevel.Information, "started", null, "job=42"),
                new LogEvent(LogLevel.Information, "action", null, "job=42"),
                new LogEvent(LogLevel.Information, "after the await", null, "job=42"),
                new LogEvent(LogLevel.Information, "stopped", null, "job=42"),
                new LogEvent(LogLevel.Information, "outside of the main thread", null),
            ],
            loggerAuditing.Events);
    }

    [Fact]
    public async Task WhatHappensToAnEndpointIsLogged()
    {
        // Tests run in parallel, so the attribute marks the messages of this one
        var context = new Dictionary<string, string> { ["test"] = "log" };
        using IDisposable? scope = MdcUtils.WithContext(context);
        using var ofServers = new LoggerAuditing(typeof(LocalRpcServer), LogLevel.Debug);
        using var ofServices = new LoggerAuditing(typeof(LocalRpcService), LogLevel.Debug);
        var error = new InvalidOperationException("an error");

        IRpcService rpcService = IRpcSystem.Load().LocalServiceBuilder(new Configuration()).CreateAndStart();
        var endpoint = new TestingRpcEndpoint(rpcService, "good", context);
        var failing = new TestingRpcEndpoint(rpcService, "bad", context)
        {
            OnStartAction = () => throw error,
        };
        await rpcService.Connect<IRpcGateway>("rpc://flink/good");
        endpoint.RunAsync(DoNothing);
        endpoint.Start();
        endpoint.RunAsync(() => throw error);
        await endpoint.CloseAsync().OrTimeout();
        endpoint.RunAsync(DoNothing);
        await Assert.ThrowsAsync<RecipientUnreachableException>(() => endpoint.Flush().OrTimeout());
        failing.Start();
        await Assert.ThrowsAsync<RpcException>(() => failing.TerminationFuture.OrTimeout());
        Task closed = rpcService.CloseAsync();
        _ = rpcService.CloseAsync();
        await Assert.ThrowsAsync<RpcException>(() => closed.OrTimeout());

        const string action = "RunAsync(FlinkNet.Tests.Runtime.Rpc.RpcEndpointLifecycleTest.DoNothing)";
        Type type = typeof(TestingRpcEndpoint);
        Exception? failure = failing.TerminationFuture.Exception!.InnerException;
        Assert.Equal(
            [
                (LogLevel.Information, $"The rpc endpoint {type} has not been started yet. Discarding "
                    + $"message {action} until processing is started.", null),
                (LogLevel.Error, "Caught exception while executing runnable in main thread.", error),
                (LogLevel.Debug, "The RpcEndpoint good terminated successfully.", null),
                (LogLevel.Debug, $"Could not deliver message {action} with no sender to recipient "
                    + "rpc://flink/good. This indicates that the endpoint has terminated.", null),
                (LogLevel.Information, "The RpcEndpoint bad failed.", failure),
            ],
            GetEvents(ofServers));
        Assert.Equal(
            [
                (LogLevel.Information, $"Starting RPC endpoint for {type} at rpc://flink/good .", null),
                (LogLevel.Information, $"Starting RPC endpoint for {type} at rpc://flink/bad .", null),
                (LogLevel.Debug, "Try to connect to remote RPC endpoint with address rpc://flink/good. "
                    + $"Returning a {typeof(IRpcGateway)} gateway.", null),
                (LogLevel.Information, "Stopping RPC service.", null),
                (LogLevel.Information, "Stopped RPC service.", null),
            ],
            GetEvents(ofServices));

        static IEnumerable<(LogLevel Level, string Message, Exception? Exception)> GetEvents(
            LoggerAuditing auditing) =>
            auditing.Events
                .Where(logEvent => logEvent.ContextData == "test=log")
                .Select(logEvent => (logEvent.Level, logEvent.Message, logEvent.Exception));
    }

    private static void DoNothing()
    {
    }

    private sealed class LoggingEndpoint(IRpcService rpcService, IReadOnlyDictionary<string, string> context)
        : TestingRpcEndpoint(rpcService, loggingContext: context)
    {
        public void LogMessage(string message) => Log.LogInformation("{Message}", message);

        public async Task LogAfter(Task task)
        {
            await task;
            LogMessage("after the await");
        }

        protected override void OnStart() => LogMessage("started");

        protected override Task OnStop()
        {
            LogMessage("stopped");
            return Task.CompletedTask;
        }
    }

    private sealed class Resource(Action onDispose) : IDisposable
    {
        public void Dispose() => onDispose();

        public override string ToString() => "the resource";
    }

    /// <summary>A service that is closed as soon as it knows an endpoint.</summary>
    private sealed class ImpatientRpcService : IRpcService
    {
        private readonly IRpcService _rpcService =
            IRpcSystem.Load().LocalServiceBuilder(new Configuration()).CreateAndStart();

        public string Address => _rpcService.Address;

        public int Port => _rpcService.Port;

        public IScheduledExecutor ScheduledExecutor => _rpcService.ScheduledExecutor;

        public IRpcServer StartServer(
            RpcEndpoint rpcEndpoint, IReadOnlyDictionary<string, string> loggingContext)
        {
            IRpcServer server = _rpcService.StartServer(rpcEndpoint, loggingContext);
            CloseAsync().OrTimeout().GetAwaiter().GetResult();
            return server;
        }

        public Task CloseAsync() => _rpcService.CloseAsync();

        public void StopServer(IRpcServer selfGateway) => _rpcService.StopServer(selfGateway);

        public TGateway GetSelfGateway<TGateway>(IRpcServer rpcServer)
            where TGateway : class, IRpcGateway => _rpcService.GetSelfGateway<TGateway>(rpcServer);

        public Task<TGateway> Connect<TGateway>(string address)
            where TGateway : class, IRpcGateway => _rpcService.Connect<TGateway>(address);

        public Task<TGateway> Connect<TFencingToken, TGateway>(string address, TFencingToken fencingToken)
            where TFencingToken : notnull
            where TGateway : class, IFencedRpcGateway<TFencingToken> =>
            _rpcService.Connect<TFencingToken, TGateway>(address, fencingToken);
    }
}
