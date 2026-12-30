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
using FlinkNet.Runtime.Concurrent;
using FlinkNet.Runtime.Rpc;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Util.Concurrent;
using Xunit;

namespace FlinkNet.Tests.Runtime.Rpc;

/// <summary>Tests for the RpcEndpoint, its self gateways and MainThreadExecutor scheduling command.</summary>
public class RpcEndpointTest(RpcServiceFixture fixture) : IClassFixture<RpcServiceFixture>
{
    private readonly IRpcService _rpcService = fixture.RpcService;

    /// <summary>Tests that we can obtain the self gateway from a RpcEndpoint and can interact with it via the
    /// self gateway.</summary>
    [Fact]
    public async Task TestSelfGateway()
    {
        const int expectedValue = 1337;
        var baseEndpoint = new BaseEndpoint(_rpcService, expectedValue);

        baseEndpoint.Start();

        IBaseGateway baseGateway = baseEndpoint.GetSelfGateway<IBaseGateway>();

        Assert.Equal(expectedValue, await baseGateway.Foobar().OrTimeout());
        Assert.Same(baseGateway, baseEndpoint.GetSelfGateway<IBaseGateway>());

        await Terminate(baseEndpoint);
    }

    /// <summary>Tests that we cannot accidentally obtain a wrong self gateway type which is not implemented
    /// by the RpcEndpoint.</summary>
    [Fact]
    public async Task TestWrongSelfGateway()
    {
        var baseEndpoint = new BaseEndpoint(_rpcService, 1337);

        baseEndpoint.Start();

        Assert.Throws<InvalidCastException>(() => baseEndpoint.GetSelfGateway<IDifferentGateway>());

        await Terminate(baseEndpoint);
    }

    /// <summary>Tests that we can extend existing RpcEndpoints and can communicate with them via the self
    /// gateways.</summary>
    [Fact]
    public async Task TestEndpointInheritance()
    {
        const int foobar = 1;
        const int barfoo = 2;
        const string foo = "foobar";

        var endpoint = new ExtendedEndpoint(_rpcService, foobar, barfoo, foo);

        endpoint.Start();

        IBaseGateway baseGateway = endpoint.GetSelfGateway<IBaseGateway>();
        IExtendedGateway extendedGateway = endpoint.GetSelfGateway<IExtendedGateway>();
        IDifferentGateway differentGateway = endpoint.GetSelfGateway<IDifferentGateway>();

        Assert.Equal(foobar, await baseGateway.Foobar().OrTimeout());
        Assert.Equal(foobar, await extendedGateway.Foobar().OrTimeout());
        Assert.Equal(barfoo, await extendedGateway.Barfoo().OrTimeout());
        Assert.Equal(foo, await differentGateway.Foo().OrTimeout());

        await Terminate(endpoint);
    }

    /// <summary>Tests that the RPC is running after it has been started.</summary>
    [Fact]
    public async Task TestRunningState()
    {
        var endpoint = new RunningStateTestingEndpoint(_rpcService, Task.CompletedTask);
        IRunningStateTestingEndpointGateway gateway =
            endpoint.GetSelfGateway<IRunningStateTestingEndpointGateway>();

        endpoint.Start();
        Assert.True(await gateway.QueryIsRunningFlag().OrTimeout());

        await Terminate(endpoint);
    }

    /// <summary>Tests that the RPC is not running if it is being stopped.</summary>
    [Fact]
    public async Task TestNotRunningState()
    {
        var stopFuture = new TaskCompletionSource();
        var endpoint = new RunningStateTestingEndpoint(_rpcService, stopFuture.Task);
        IRunningStateTestingEndpointGateway gateway =
            endpoint.GetSelfGateway<IRunningStateTestingEndpointGateway>();

        endpoint.Start();
        Task terminationFuture = endpoint.CloseAsync();
        await endpoint.OnStopCalled.OrTimeout();

        Assert.False(await gateway.QueryIsRunningFlag().OrTimeout());

        stopFuture.SetResult();
        await terminationFuture.OrTimeout();
        Assert.True(endpoint.ValidateResourceClosed());
    }

    /// <summary>Tests executing the action in the main thread of the underlying RPC endpoint.</summary>
    [Fact]
    public async Task TestExecute()
    {
        var endpoint = new BaseEndpoint(_rpcService);
        var asyncExecutionFuture = new TaskCompletionSource();
        endpoint.Start();

        endpoint.MainThreadExecutor.Execute(
            () =>
            {
                endpoint.ValidateRunsInMainThread();
                asyncExecutionFuture.SetResult();
            });

        await asyncExecutionFuture.Task.OrTimeout();
        await Terminate(endpoint);
    }

    [Fact]
    public Task TestScheduleRunnableWithDelay() =>
        TestScheduleWithDelay((mainThreadExecutor, delay) => mainThreadExecutor.Schedule(() => { }, delay));

    [Fact]
    public Task TestScheduleCallableWithDelay() =>
        TestScheduleWithDelay((mainThreadExecutor, delay) => mainThreadExecutor.Schedule(() => 1, delay));

    private static async Task TestScheduleWithDelay(
        Func<MainThreadExecutor, TimeSpan, IScheduledFuture> scheduler)
    {
        var taskCompletedFuture = new TaskCompletionSource<long>();
        using var mainThreadExecutor = new MainThreadExecutor(
            new TestMainThreadExecutable(_ => taskCompletedFuture.SetResult(Stopwatch.GetTimestamp())),
            () => { },
            "foobar");

        var expectedDelay = TimeSpan.FromMilliseconds(300);
        long start = Stopwatch.GetTimestamp();
        scheduler(mainThreadExecutor, expectedDelay);

        long stop = await taskCompletedFuture.Task.OrTimeout();
        Assert.True(Stopwatch.GetElapsedTime(start, stop) >= expectedDelay);
    }

    [Fact]
    public void TestScheduleRunnableAfterClose() =>
        TestScheduleAfterClose((mainThreadExecutor, delay) => mainThreadExecutor.Schedule(() => { }, delay));

    [Fact]
    public void TestScheduleCallableAfterClose() =>
        TestScheduleAfterClose((mainThreadExecutor, delay) => mainThreadExecutor.Schedule(() => 1, delay));

    private static void TestScheduleAfterClose(Func<MainThreadExecutor, TimeSpan, IScheduledFuture> scheduler)
    {
        bool isExecuted = false;
        var mainThreadExecutor = new MainThreadExecutor(
            new TestMainThreadExecutable(_ => isExecuted = true), () => { }, "foobar");

        mainThreadExecutor.Dispose();

        IScheduledFuture future = scheduler(mainThreadExecutor, TimeSpan.Zero);
        Assert.False(isExecuted);
        // PORT NOTE: in Java, whoever waits for the future waits forever
        Assert.True(future.Completion.IsCanceled);
        Assert.True(mainThreadExecutor.ValidateScheduledExecutorClosed());
    }

    [Fact]
    public Task TestCancelScheduledRunnable() =>
        TestCancelScheduledTask(
            (mainThreadExecutor, action, delay) => mainThreadExecutor.Schedule(action, delay));

    [Fact]
    public Task TestCancelScheduledCallable() =>
        TestCancelScheduledTask(
            (mainThreadExecutor, action, delay) => mainThreadExecutor.Schedule<object?>(
                () =>
                {
                    action();
                    return null;
                },
                delay));

    private static async Task TestCancelScheduledTask(
        Func<MainThreadExecutor, Action, TimeSpan, IScheduledFuture> scheduler)
    {
        var mainThread = new TaskCompletionSource<Action>();
        using var mainThreadExecutor = new MainThreadExecutor(
            new TestMainThreadExecutable(mainThread.SetResult), () => { }, "foobar");
        bool isExecuted = false;

        // One that is not due yet, and one that the main thread has not executed yet
        IScheduledFuture notDue =
            scheduler(mainThreadExecutor, () => isExecuted = true, TimeSpan.FromHours(1));
        IScheduledFuture due = scheduler(mainThreadExecutor, () => isExecuted = true, TimeSpan.Zero);
        Action execute = await mainThread.Task.OrTimeout();

        foreach (IScheduledFuture scheduledFuture in new[] { notDue, due })
        {
            Assert.True(scheduledFuture.Cancel());
            Assert.False(scheduledFuture.Cancel());
            Assert.True(scheduledFuture.Completion.IsCanceled);
        }

        execute();
        Assert.False(isExecuted);
    }

    /// <summary>
    /// Tests executing the function in the main thread of the underlying RPC service, returning a task for
    /// the result of the function. If the function is not completed within the given timeout, then the task
    /// will be failed with a TimeoutException.
    /// </summary>
    [Fact]
    public async Task TestCallAsync()
    {
        var endpoint = new BaseEndpoint(_rpcService);
        const int expectedInteger = 12345;

        endpoint.Start();
        Task<int> integerFuture = endpoint.CallAsync(
            () =>
            {
                endpoint.ValidateRunsInMainThread();
                return expectedInteger;
            },
            TimeSpan.FromSeconds(10));
        Assert.Equal(expectedInteger, await integerFuture.OrTimeout());

        await Terminate(endpoint);
    }

    /// <summary>Make the function take some time more than specified timeout, so TimeoutException is
    /// expected.</summary>
    [Fact]
    public async Task TestCallAsyncTimeout()
    {
        var endpoint = new BaseEndpoint(_rpcService);
        using var latch = new ManualResetEventSlim();
        endpoint.Start();

        Task<int> future = endpoint.CallAsync(
            () =>
            {
                latch.WaitOrTimeout();
                return 12345;
            },
            TimeSpan.FromMilliseconds(100));

        var exception = await Assert.ThrowsAsync<TimeoutException>(() => future.OrTimeout());
        Assert.StartsWith("Invocation of [CallAsync(", exception.Message);

        latch.Set();
        await Terminate(endpoint);
    }

    private static async Task Terminate(RpcEndpoint endpoint)
    {
        await RpcUtils.TerminateRpcEndpoint(endpoint).OrTimeout();
        Assert.True(endpoint.ValidateResourceClosed());
    }

    // ------------------------------------------------------------------------
    //  test RPC endpoints
    // ------------------------------------------------------------------------

    private interface IBaseGateway : IRpcGateway
    {
        Task<int> Foobar();
    }

    private interface IExtendedGateway : IBaseGateway
    {
        Task<int> Barfoo();
    }

    private interface IDifferentGateway : IRpcGateway
    {
        Task<string> Foo();
    }

    private class BaseEndpoint(IRpcService rpcService, int foobarValue = int.MaxValue)
        : RpcEndpoint(rpcService), IBaseGateway
    {
        public new IComponentMainThreadExecutor MainThreadExecutor => base.MainThreadExecutor;

        public Task<int> Foobar() => Task.FromResult(foobarValue);

        public new Task<T> CallAsync<T>(Func<T> callable, TimeSpan timeout) =>
            base.CallAsync(callable, timeout);
    }

    private class ExtendedEndpoint(IRpcService rpcService, int foobarValue, int barfooValue, string fooString)
        : BaseEndpoint(rpcService, foobarValue), IExtendedGateway, IDifferentGateway
    {
        public Task<int> Barfoo() => Task.FromResult(barfooValue);

        public Task<string> Foo() => Task.FromResult(fooString);
    }

    private interface IRunningStateTestingEndpointGateway : IRpcGateway
    {
        Task<bool> QueryIsRunningFlag();
    }

    private class RunningStateTestingEndpoint(IRpcService rpcService, Task stopFuture)
        : RpcEndpoint(rpcService), IRunningStateTestingEndpointGateway
    {
        private readonly TaskCompletionSource _onStopCalled = new();

        public Task OnStopCalled => _onStopCalled.Task;

        public Task<bool> QueryIsRunningFlag() => Task.FromResult(IsRunning);

        protected override Task OnStop()
        {
            _onStopCalled.SetResult();
            return stopFuture;
        }
    }

    private class TestMainThreadExecutable(Action<Action> scheduleRunAsyncConsumer) : IMainThreadExecutable
    {
        public void RunAsync(Action runnable) => scheduleRunAsyncConsumer(runnable);

        public Task<T> CallAsync<T>(Func<T> callable, TimeSpan callTimeout) =>
            throw new NotSupportedException();

        public Task<T> CallAsync<T>(Func<Task<T>> callable, TimeSpan callTimeout) =>
            throw new NotSupportedException();

        public Task CallAsync(Func<Task> callable, TimeSpan callTimeout) => throw new NotSupportedException();

        public void ScheduleRunAsync(Action runnable, TimeSpan delay) => scheduleRunAsyncConsumer(runnable);
    }
}
