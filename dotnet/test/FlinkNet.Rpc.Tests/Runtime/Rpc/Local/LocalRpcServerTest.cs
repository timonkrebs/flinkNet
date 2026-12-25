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
using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Runtime.Rpc.Local;

/// <summary>Tests for the <see cref="LocalRpcServer"/>. Port of Java's PekkoRpcActorTest.</summary>
public class LocalRpcServerTest(RpcServiceFixture fixture) : IClassFixture<RpcServiceFixture>
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(10);

    private readonly IRpcService _rpcService = fixture.RpcService;

    /// <summary>Tests that the rpc endpoint and the associated rpc gateway have the same addresses.</summary>
    [Fact]
    public async Task TestAddressResolution()
    {
        var rpcEndpoint = new DummyRpcEndpoint(_rpcService);

        IDummyRpcGateway rpcGateway = await _rpcService.Connect<IDummyRpcGateway>(rpcEndpoint.Address);

        Assert.Equal(rpcEndpoint.Address, rpcGateway.Address);
        Assert.Equal("localhost", rpcGateway.Hostname);
    }

    /// <summary>Tests that a <see cref="RpcConnectionException"/> is thrown if the rpc endpoint cannot be
    /// connected to.</summary>
    [Fact]
    public async Task TestFailingAddressResolution()
    {
        Task<IDummyRpcGateway> futureRpcGateway = _rpcService.Connect<IDummyRpcGateway>("foobar");

        await Assert.ThrowsAsync<RpcConnectionException>(() => futureRpcGateway);
    }

    /// <summary>Tests that messages are discarded until the corresponding <see cref="RpcEndpoint"/> has been
    /// started.</summary>
    [Fact]
    public async Task TestMessageDiscarding()
    {
        const int expectedValue = 1337;

        var rpcEndpoint = new DummyRpcEndpoint(_rpcService);

        IDummyRpcGateway rpcGateway = rpcEndpoint.GetSelfGateway<IDummyRpcGateway>();

        // this message should be discarded and complete with an exception
        await Assert.ThrowsAsync<EndpointNotStartedException>(() => rpcGateway.Foobar().OrTimeout());

        // set a new value which we expect to be returned
        rpcEndpoint.FoobarValue = expectedValue;

        // start the endpoint so that it can process messages
        rpcEndpoint.Start();

        // send the rpc again; now we should receive a result :-)
        Assert.Equal(expectedValue, await rpcGateway.Foobar().OrTimeout());

        await rpcEndpoint.CloseAsync().OrTimeout();
    }

    /// <summary>Tests that we can wait for a RpcEndpoint to terminate.</summary>
    [Fact]
    public async Task TestRpcEndpointTerminationFuture()
    {
        var rpcEndpoint = new DummyRpcEndpoint(_rpcService);
        rpcEndpoint.Start();

        Task terminationFuture = rpcEndpoint.TerminationFuture;

        Assert.False(terminationFuture.IsCompleted);

        _rpcService.ScheduledExecutor.Execute(() => rpcEndpoint.CloseAsync());

        // wait until the rpc endpoint has terminated
        await terminationFuture.OrTimeout();
    }

    [Fact]
    public async Task TestExceptionPropagation()
    {
        var rpcEndpoint = new ExceptionalEndpoint(_rpcService);
        rpcEndpoint.Start();

        IExceptionalGateway rpcGateway = rpcEndpoint.GetSelfGateway<IExceptionalGateway>();

        var exception =
            await Assert.ThrowsAsync<FlinkRuntimeException>(() => rpcGateway.DoStuff().OrTimeout());
        Assert.Equal("my super specific test exception", exception.Message);
    }

    [Fact]
    public async Task TestExceptionPropagationFuturePiping()
    {
        var rpcEndpoint = new ExceptionalFutureEndpoint(_rpcService);
        rpcEndpoint.Start();

        IExceptionalGateway rpcGateway = rpcEndpoint.GetSelfGateway<IExceptionalGateway>();

        var exception = await Assert.ThrowsAsync<FlinkException>(() => rpcGateway.DoStuff().OrTimeout());
        Assert.Equal("some test", exception.Message);
    }

    /// <summary>Tests that exception thrown in the onStop method are returned by the termination
    /// future.</summary>
    [Fact]
    public async Task TestOnStopExceptionPropagation()
    {
        var rpcEndpoint = new FailingOnStopEndpoint(_rpcService, "FailingOnStopEndpoint");
        rpcEndpoint.Start();

        await Assert.ThrowsAsync<OnStopException>(() => rpcEndpoint.CloseAsync().OrTimeout());
    }

    /// <summary>Checks that the onStop callback is executed within the main thread.</summary>
    [Fact]
    public async Task TestOnStopExecutedByMainThread()
    {
        var endpoint = new MainThreadCheckingEndpoint(_rpcService);
        endpoint.Start();

        // check that we executed the onStop method in the main thread, otherwise an exception would be thrown
        // here.
        await endpoint.CloseAsync().OrTimeout();

        Assert.True(endpoint.HasStopped);
    }

    /// <summary>Tests that endpoints are properly terminated when the rpc service is shut down.</summary>
    [Fact]
    public async Task TestActorTerminationWhenServiceShutdown()
    {
        var service = new RpcServiceFixture();
        var rpcEndpoint = new SimpleRpcEndpoint(service.RpcService, nameof(SimpleRpcEndpoint));

        rpcEndpoint.Start();

        Task terminationFuture = rpcEndpoint.TerminationFuture;

        Task closed = service.RpcService.CloseAsync();

        await terminationFuture.OrTimeout();
        await closed.OrTimeout();
    }

    /// <summary>Tests that the endpoint only completes after the asynchronous post stop action has
    /// completed.</summary>
    [Fact]
    public async Task TestActorTerminationWithAsynchronousOnStopAction()
    {
        var onStopFuture = new TaskCompletionSource();
        var endpoint = new AsynchronousOnStopEndpoint(_rpcService, onStopFuture.Task);

        endpoint.Start();

        Task terminationFuture = endpoint.CloseAsync();

        Assert.False(terminationFuture.IsCompleted);

        onStopFuture.SetResult();

        // the onStopFuture completion should allow the endpoint to terminate
        await terminationFuture.OrTimeout();
    }

    /// <summary>Tests that we can still run commands via the main thread executor when the onStop method is
    /// called.</summary>
    [Fact]
    public async Task TestMainThreadExecutionOnStop()
    {
        var endpoint = new MainThreadExecutorOnStopEndpoint(_rpcService);

        endpoint.Start();

        await endpoint.CloseAsync().OrTimeout();
    }

    /// <summary>Tests that when the onStop future completes that no other messages will be
    /// processed.</summary>
    [Fact]
    public async Task TestOnStopFutureCompletionDirectlyTerminatesRpcActor()
    {
        var onStopFuture = new TaskCompletionSource();
        var endpoint = new TerminatingAfterOnStopFutureCompletionEndpoint(_rpcService, onStopFuture.Task);

        endpoint.Start();

        IAsyncOperationGateway asyncOperationGateway = endpoint.GetSelfGateway<IAsyncOperationGateway>();

        Task terminationFuture = endpoint.CloseAsync();

        Assert.False(terminationFuture.IsCompleted);

        Task<int> firstAsyncOperationFuture = asyncOperationGateway.AsyncOperation(Timeout);
        Task<int> secondAsyncOperationFuture = asyncOperationGateway.AsyncOperation(Timeout);

        endpoint.AwaitEnterAsyncOperation();

        // complete stop operation which should prevent the second async operation from being executed
        onStopFuture.SetResult();

        // we can only complete the termination after the first async operation has been completed
        Assert.False(terminationFuture.IsCompleted);

        endpoint.TriggerUnblockAsyncOperation();

        Assert.Equal(42, await firstAsyncOperationFuture.OrTimeout());

        await terminationFuture.OrTimeout();

        Assert.Equal(1, endpoint.NumberAsyncOperationCalls);
        await Assert.ThrowsAsync<RecipientUnreachableException>(() => secondAsyncOperationFuture.OrTimeout());
    }

    /// <summary>Tests that the <see cref="RpcEndpoint.OnStart"/> method is called when the
    /// <see cref="RpcEndpoint"/> is started.</summary>
    [Fact]
    public async Task TestOnStartIsCalledWhenRpcEndpointStarts()
    {
        var onStartEndpoint = new OnStartEndpoint(_rpcService, null);

        onStartEndpoint.Start();
        await onStartEndpoint.OnStartCalled.OrTimeout();

        await onStartEndpoint.CloseAsync().OrTimeout();
    }

    /// <summary>Tests that if onStart fails, then the endpoint terminates.</summary>
    [Fact]
    public async Task TestOnStartFails()
    {
        var testException = new FlinkException("Test exception");
        var onStartEndpoint = new OnStartEndpoint(_rpcService, testException);

        onStartEndpoint.Start();
        await onStartEndpoint.OnStartCalled.OrTimeout();

        var exception =
            await Assert.ThrowsAsync<RpcException>(() => onStartEndpoint.TerminationFuture.OrTimeout());
        Assert.Equal($"Could not start RpcEndpoint {onStartEndpoint.EndpointId}.", exception.Message);
        Assert.Same(testException, exception.InnerException);
    }

    /// <summary>
    /// Tests that multiple termination calls won't trigger the onStop action multiple times. Note that this
    /// test is a probabilistic test which only fails sometimes without the fix. See FLINK-16703.
    /// </summary>
    [Fact]
    public async Task CallsOnStopOnlyOnce()
    {
        var onStopFuture = new TaskCompletionSource();
        var endpoint = new OnStopCountingRpcEndpoint(_rpcService, onStopFuture.Task);

        endpoint.Start();

        // try to terminate the endpoint twice
        _ = endpoint.CloseAsync();
        _ = endpoint.CloseAsync();

        await endpoint.OnStopHasBeenCalled.OrTimeout();

        onStopFuture.SetResult();

        await endpoint.TerminationFuture.OrTimeout();

        Assert.Equal(1, endpoint.NumOnStopCalls);
    }

    [Fact]
    public async Task CanReuseEndpointNameAfterTermination()
    {
        const string endpointName = "not_unique";
        var simpleRpcEndpoint1 = new SimpleRpcEndpoint(_rpcService, endpointName);
        simpleRpcEndpoint1.Start();
        await simpleRpcEndpoint1.CloseAsync().OrTimeout();

        await using var simpleRpcEndpoint2 = new SimpleRpcEndpoint(_rpcService, endpointName);
        simpleRpcEndpoint2.Start();

        Assert.Equal(simpleRpcEndpoint1.Address, simpleRpcEndpoint2.Address);
    }

    [Fact]
    public async Task TerminationFutureDoesNotBlockRpcEndpointCreation()
    {
        var simpleRpcEndpoint = new SimpleRpcEndpoint(_rpcService, "foobar");

        // Creating a new RpcEndpoint within the termination future ensures that completing the termination
        // future won't block the RpcService
        Task<SimpleRpcEndpoint> foobar2 = simpleRpcEndpoint.TerminationFuture.ContinueWith(
            _ => new SimpleRpcEndpoint(_rpcService, "foobar2"),
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);

        _ = simpleRpcEndpoint.CloseAsync();

        SimpleRpcEndpoint simpleRpcEndpoint2 = await foobar2.OrTimeout();
        await simpleRpcEndpoint2.CloseAsync().OrTimeout();
    }

    [Fact]
    public async Task ResolvesRunningRpcActor()
    {
        const string endpointName = "foobar";

        await using var simpleRpcEndpoint1 =
            new SimpleRpcEndpoint(_rpcService, RpcServiceUtils.CreateRandomName(endpointName));
        await using var simpleRpcEndpoint2 =
            new SimpleRpcEndpoint(_rpcService, RpcServiceUtils.CreateRandomName(endpointName));

        await simpleRpcEndpoint1.CloseAsync().OrTimeout();

        string wildcardName = RpcServiceUtils.CreateWildcardName(endpointName);
        IRpcGateway rpcGateway = await _rpcService.Connect<IRpcGateway>($"rpc://flink/{wildcardName}");

        Assert.Equal(simpleRpcEndpoint2.Address, rpcGateway.Address);
    }

    [Fact]
    public async Task CanRespondWithNullValueLocally()
    {
        await using var nullRespondingEndpoint = new NullRespondingEndpoint(_rpcService);
        nullRespondingEndpoint.Start();

        INullRespondingGateway selfGateway = nullRespondingEndpoint.GetSelfGateway<INullRespondingGateway>();

        Assert.Null(await selfGateway.Foobar().OrTimeout());
    }

    [Fact]
    public async Task CanRespondWithSynchronousNullValueLocally()
    {
        await using var nullRespondingEndpoint = new NullRespondingEndpoint(_rpcService);
        nullRespondingEndpoint.Start();

        INullRespondingGateway selfGateway = nullRespondingEndpoint.GetSelfGateway<INullRespondingGateway>();

        Assert.Null(selfGateway.SynchronousFoobar());
        Assert.Null(selfGateway.SynchronousText());
    }

    /// <summary>
    /// Verifies that actions scheduled via the main thread executor are eventually run while adhering to the
    /// provided delays.
    ///
    /// <para>This test does not assert any upper bounds for how late something is run, because that would
    /// make the test unstable in some environments, and there is no guarantee that such an upper bound exists
    /// in the first place.</para>
    /// </summary>
    [Fact]
    public async Task TestScheduling()
    {
        await using var endpoint = new SchedulingRpcEndpoint(_rpcService);

        endpoint.Start();

        ISchedulingRpcEndpointGateway gateway = endpoint.GetSelfGateway<ISchedulingRpcEndpointGateway>();

        var scheduleRunnableFuture = new TaskCompletionSource<long>();
        var scheduleCallableFuture = new TaskCompletionSource<long>();
        var executeFuture = new TaskCompletionSource();

        long scheduleTime = Stopwatch.GetTimestamp();
        gateway.Schedule(scheduleRunnableFuture, scheduleCallableFuture, executeFuture);

        Assert.True(
            Stopwatch.GetElapsedTime(scheduleTime, await scheduleRunnableFuture.Task.OrTimeout())
            >= SchedulingRpcEndpoint.Delay);
        Assert.True(
            Stopwatch.GetElapsedTime(scheduleTime, await scheduleCallableFuture.Task.OrTimeout())
            >= SchedulingRpcEndpoint.Delay);
        // Execute() calls don't have a delay attached, so we just check that it was run at all
        await executeFuture.Task.OrTimeout();
    }

    // ------------------------------------------------------------------------
    //  Test endpoints and interfaces
    // ------------------------------------------------------------------------

    internal interface IDummyRpcGateway : IRpcGateway
    {
        Task<int> Foobar();
    }

    internal class DummyRpcEndpoint(IRpcService rpcService) : RpcEndpoint(rpcService), IDummyRpcGateway
    {
        private volatile int _foobar = 42;

        public int FoobarValue
        {
            set => _foobar = value;
        }

        public Task<int> Foobar() => Task.FromResult(_foobar);
    }

    // ------------------------------------------------------------------------

    private interface INullRespondingGateway : IRpcGateway
    {
        Task<int?> Foobar();

        int? SynchronousFoobar();

        string? SynchronousText();
    }

    private class NullRespondingEndpoint(IRpcService rpcService)
        : RpcEndpoint(rpcService), INullRespondingGateway
    {
        public Task<int?> Foobar() => Task.FromResult<int?>(null);

        public int? SynchronousFoobar() => null;

        public string? SynchronousText() => null;
    }

    // ------------------------------------------------------------------------

    private interface IExceptionalGateway : IRpcGateway
    {
        Task<int> DoStuff();
    }

    private class ExceptionalEndpoint(IRpcService rpcService) : RpcEndpoint(rpcService), IExceptionalGateway
    {
        public Task<int> DoStuff() => throw new FlinkRuntimeException("my super specific test exception");
    }

    private class ExceptionalFutureEndpoint(IRpcService rpcService)
        : RpcEndpoint(rpcService), IExceptionalGateway
    {
        public Task<int> DoStuff()
        {
            var future = new TaskCompletionSource<int>();

            // complete the future slightly in the, well, future...
            new Thread(
                () =>
                {
                    Thread.Sleep(10);
                    future.SetException(new FlinkException("some test"));
                }).Start();

            return future.Task;
        }
    }

    // ------------------------------------------------------------------------

    internal class SimpleRpcEndpoint(IRpcService rpcService, string endpointId)
        : RpcEndpoint(rpcService, endpointId);

    private class MainThreadCheckingEndpoint(IRpcService rpcService) : RpcEndpoint(rpcService)
    {
        public bool HasStopped { get; private set; }

        protected override Task OnStop()
        {
            ValidateRunsInMainThread();
            HasStopped = true;
            return Task.CompletedTask;
        }
    }

    // ------------------------------------------------------------------------

    private class FailingOnStopEndpoint(IRpcService rpcService, string endpointId)
        : RpcEndpoint(rpcService, endpointId)
    {
        protected override Task OnStop() => Task.FromException(new OnStopException("Test exception."));
    }

    internal class OnStopException(string message) : FlinkException(message);

    // ------------------------------------------------------------------------

    internal class AsynchronousOnStopEndpoint(IRpcService rpcService, Task onStopFuture)
        : RpcEndpoint(rpcService)
    {
        protected override Task OnStop() => onStopFuture;
    }

    // ------------------------------------------------------------------------

    private class MainThreadExecutorOnStopEndpoint(IRpcService rpcService) : RpcEndpoint(rpcService)
    {
        protected override Task OnStop()
        {
            var executed = new TaskCompletionSource();
            MainThreadExecutor.Execute(
                () =>
                {
                    ValidateRunsInMainThread();
                    executed.SetResult();
                });
            return executed.Task;
        }
    }

    // ------------------------------------------------------------------------

    private interface IAsyncOperationGateway : IRpcGateway
    {
        Task<int> AsyncOperation([RpcTimeout] TimeSpan timeout);
    }

    private class TerminatingAfterOnStopFutureCompletionEndpoint(IRpcService rpcService, Task onStopFuture)
        : RpcEndpoint(rpcService), IAsyncOperationGateway
    {
        private readonly ManualResetEventSlim _blockAsyncOperation = new();
        private readonly ManualResetEventSlim _enterAsyncOperation = new();
        private int _asyncOperationCounter;

        public int NumberAsyncOperationCalls => Volatile.Read(ref _asyncOperationCounter);

        public Task<int> AsyncOperation(TimeSpan timeout)
        {
            Interlocked.Increment(ref _asyncOperationCounter);
            _enterAsyncOperation.Set();
            _blockAsyncOperation.WaitOrTimeout();
            return Task.FromResult(42);
        }

        public void AwaitEnterAsyncOperation() => _enterAsyncOperation.WaitOrTimeout();

        public void TriggerUnblockAsyncOperation() => _blockAsyncOperation.Set();

        protected override Task OnStop() => onStopFuture;
    }

    // ------------------------------------------------------------------------

    private class OnStartEndpoint : RpcEndpoint
    {
        private readonly TaskCompletionSource _onStartCalled = new();
        private readonly Exception? _exception;

        public OnStartEndpoint(IRpcService rpcService, Exception? exception)
            : base(rpcService)
        {
            _exception = exception;
            // remove this endpoint from the rpc service once it terminates (normally or exceptionally)
            TerminationFuture.ContinueWith(_ => CloseAsync());
        }

        public Task OnStartCalled => _onStartCalled.Task;

        protected override void OnStart()
        {
            ValidateRunsInMainThread();
            _onStartCalled.SetResult();
            if (_exception is not null)
            {
                throw _exception;
            }
        }
    }

    // ------------------------------------------------------------------------

    private class OnStopCountingRpcEndpoint(IRpcService rpcService, Task onStopFuture)
        : RpcEndpoint(rpcService)
    {
        private readonly TaskCompletionSource _onStopHasBeenCalled = new();
        private int _numOnStopCalls;

        public int NumOnStopCalls => Volatile.Read(ref _numOnStopCalls);

        public Task OnStopHasBeenCalled => _onStopHasBeenCalled.Task;

        protected override Task OnStop()
        {
            _onStopHasBeenCalled.TrySetResult();
            Interlocked.Increment(ref _numOnStopCalls);
            return onStopFuture;
        }
    }

    // ------------------------------------------------------------------------

    private interface ISchedulingRpcEndpointGateway : IRpcGateway
    {
        void Schedule(
            TaskCompletionSource<long> scheduleRunnableFuture,
            TaskCompletionSource<long> scheduleCallableFuture,
            TaskCompletionSource executeFuture);
    }

    private class SchedulingRpcEndpoint(IRpcService rpcService)
        : RpcEndpoint(rpcService), ISchedulingRpcEndpointGateway
    {
        public static readonly TimeSpan Delay = TimeSpan.FromMilliseconds(20);

        public void Schedule(
            TaskCompletionSource<long> scheduleRunnableFuture,
            TaskCompletionSource<long> scheduleCallableFuture,
            TaskCompletionSource executeFuture)
        {
            MainThreadExecutor.Schedule(
                () => scheduleRunnableFuture.SetResult(Stopwatch.GetTimestamp()), Delay);
            MainThreadExecutor.Schedule<object?>(
                () =>
                {
                    scheduleCallableFuture.SetResult(Stopwatch.GetTimestamp());
                    return null;
                },
                Delay);
            MainThreadExecutor.Execute(executeFuture.SetResult);
        }
    }
}
