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
using FlinkNet.Tests.TestUtils;
using Xunit;

namespace FlinkNet.Tests.Runtime.Rpc;

/// <summary>Tests that the calls and actions of an endpoint are never executed at the same time.</summary>
public class AsyncCallsTest(RpcServiceFixture fixture) : IClassFixture<RpcServiceFixture>
{
    private readonly IRpcService _rpcService = fixture.RpcService;

    [Fact]
    public async Task TestScheduleWithNoDelay()
    {
        await using var rpcEndpoint = new TestEndpoint(_rpcService);
        await RunScheduleWithNoDelayTest(
            rpcEndpoint, rpcEndpoint.Access, rpcEndpoint.RunAsync, rpcEndpoint.CallAsync);
    }

    [Fact]
    public async Task TestFencedScheduleWithNoDelay()
    {
        await using var rpcEndpoint = new FencedTestEndpoint(_rpcService);
        await RunScheduleWithNoDelayTest(
            rpcEndpoint, rpcEndpoint.Access, rpcEndpoint.RunAsync, rpcEndpoint.CallAsync);
    }

    private static async Task RunScheduleWithNoDelayTest(
        RpcEndpoint rpcEndpoint,
        ExclusiveAccess access,
        Action<Action> runAsync,
        Func<Func<string>, TimeSpan, Task<string>> callAsync)
    {
        rpcEndpoint.Start();

        ITestGateway gateway = rpcEndpoint.GetSelfGateway<ITestGateway>();

        // a bunch of gateway calls
        gateway.SomeCall();
        gateway.AnotherCall();
        gateway.SomeCall();

        // run something asynchronously
        for (int i = 0; i < 10000; i++)
        {
            runAsync(access.Check);
        }

        Task<string> result = callAsync(
            () =>
            {
                access.Check();
                return "test";
            },
            TimeSpan.FromSeconds(30));

        Assert.Equal("test", await result.OrTimeout());

        // validate that no concurrent access happened
        Assert.False(access.IsViolated, "Rpc Endpoint had concurrent access");
        Assert.Equal(10004, access.Checks);
    }

    [Fact]
    public async Task TestScheduleWithDelay()
    {
        await using var rpcEndpoint = new TestEndpoint(_rpcService);
        await RunScheduleWithDelayTest(
            rpcEndpoint, rpcEndpoint.Access, rpcEndpoint.RunAsync, rpcEndpoint.ScheduleRunAsync);
    }

    [Fact]
    public async Task TestFencedScheduleWithDelay()
    {
        await using var rpcEndpoint = new FencedTestEndpoint(_rpcService);
        await RunScheduleWithDelayTest(
            rpcEndpoint, rpcEndpoint.Access, rpcEndpoint.RunAsync, rpcEndpoint.ScheduleRunAsync);
    }

    private static async Task RunScheduleWithDelayTest(
        RpcEndpoint rpcEndpoint,
        ExclusiveAccess access,
        Action<Action> runAsync,
        Action<Action, TimeSpan> scheduleRunAsync)
    {
        var latch = new TaskCompletionSource<long>();
        var delay = TimeSpan.FromMilliseconds(10);

        rpcEndpoint.Start();

        // run something asynchronously
        runAsync(access.Check);

        long start = Stopwatch.GetTimestamp();

        scheduleRunAsync(
            () =>
            {
                access.Check();
                latch.SetResult(Stopwatch.GetTimestamp());
            },
            delay);

        long stop = await latch.Task.OrTimeout();

        // validate that no concurrent access happened
        Assert.False(access.IsViolated, "Rpc Endpoint had concurrent access");

        Assert.True(Stopwatch.GetElapsedTime(start, stop) >= delay, "call was not properly delayed");
    }

    // ------------------------------------------------------------------------
    //  test RPC endpoint
    // ------------------------------------------------------------------------

    /// <summary>Notices if two threads use it at the same time.</summary>
    private sealed class ExclusiveAccess
    {
        private int _isInUse;

        public int Checks { get; private set; }

        public bool IsViolated { get; private set; }

        public void Check()
        {
            if (Interlocked.Exchange(ref _isInUse, 1) == 1)
            {
                IsViolated = true;
            }
            Checks++;
            Volatile.Write(ref _isInUse, 0);
        }
    }

    private interface ITestGateway : IRpcGateway
    {
        void SomeCall();

        void AnotherCall();
    }

    private class TestEndpoint(IRpcService rpcService) : RpcEndpoint(rpcService), ITestGateway
    {
        public ExclusiveAccess Access { get; } = new();

        public void SomeCall() => Access.Check();

        public void AnotherCall() => Access.Check();

        public new void RunAsync(Action runnable) => base.RunAsync(runnable);

        public new void ScheduleRunAsync(Action runnable, TimeSpan delay) =>
            base.ScheduleRunAsync(runnable, delay);

        public new Task<T> CallAsync<T>(Func<T> callable, TimeSpan timeout) =>
            base.CallAsync(callable, timeout);
    }

    private class FencedTestEndpoint(IRpcService rpcService)
        : FencedRpcEndpoint<Guid>(rpcService, Guid.NewGuid()), ITestGateway
    {
        public ExclusiveAccess Access { get; } = new();

        public void SomeCall() => Access.Check();

        public void AnotherCall() => Access.Check();

        public new void RunAsync(Action runnable) => base.RunAsync(runnable);

        public new void ScheduleRunAsync(Action runnable, TimeSpan delay) =>
            base.ScheduleRunAsync(runnable, delay);

        public new Task<T> CallAsync<T>(Func<T> callable, TimeSpan timeout) =>
            base.CallAsync(callable, timeout);
    }
}
