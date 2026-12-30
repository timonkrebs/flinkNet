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

using System.Collections.Concurrent;
using FlinkNet.Core.Fs;
using FlinkNet.Runtime.Rpc;
using FlinkNet.Runtime.Rpc.Exceptions;
using FlinkNet.Runtime.Rpc.Local;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Tests.TestUtils.Logging;
using FlinkNet.Util.Concurrent;
using Microsoft.Extensions.Logging;
using Xunit;

namespace FlinkNet.Tests.Runtime.Rpc;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>Tests that the code after an <c>await</c> runs in the main thread of an endpoint.</summary>
public class AsynchronousMethodsTest(RpcServiceFixture fixture) : IClassFixture<RpcServiceFixture>
{
    private readonly IRpcService _rpcService = fixture.RpcService;

    [Fact]
    public async Task TheCodeAfterAnAwaitRunsInTheMainThread()
    {
        await using TestingRpcEndpoint endpoint = StartEndpoint();
        var signal = new TaskCompletionSource();

        Task<bool> call = endpoint.Call(
            async () =>
            {
                await signal.Task;
                endpoint.ValidateRunsInMainThread();
                await Task.Yield();
                await Task.Run(
                    () => Assert.Throws<InvalidOperationException>(endpoint.ValidateRunsInMainThread));
                return endpoint.IsRunning;
            });
        await endpoint.Flush().OrTimeout();
        Assert.False(call.IsCompleted);

        signal.SetResult();

        Assert.True(await call.OrTimeout());
    }

    [Fact]
    public async Task OtherCallsAreExecutedWhileAMethodWaits()
    {
        await using TestingRpcEndpoint endpoint = StartEndpoint();
        var signal = new TaskCompletionSource();
        var log = new List<string>();

        Task call = endpoint.Call(
            async () =>
            {
                log.Add("start");
                await signal.Task;
                log.Add("end");
            });
        endpoint.RunAsync(() => log.Add("other"));
        endpoint.RunAsync(signal.SetResult);
        await call.OrTimeout();

        Assert.Equal(["start", "other", "end"], log);
    }

    [Fact]
    public async Task TheCodeAfterAnAwaitWaitsForItsTurn()
    {
        await using TestingRpcEndpoint endpoint = StartEndpoint();
        var signal = new TaskCompletionSource();
        using var unblock = new ManualResetEventSlim();
        var log = new List<string>();

        Task call = endpoint.Call(
            async () =>
            {
                await signal.Task;
                log.Add("after the await");
            });
        await endpoint.Flush().OrTimeout();
        endpoint.RunAsync(unblock.WaitOrTimeout);
        endpoint.RunAsync(() => log.Add("sent before"));
        signal.SetResult();
        endpoint.RunAsync(() => log.Add("sent afterwards"));
        unblock.Set();
        await Task.WhenAll(call, endpoint.Flush()).OrTimeout();

        Assert.Equal(["sent before", "after the await", "sent afterwards"], log);
    }

    [Fact]
    public async Task MethodsNeedNoLock()
    {
        await using TestingRpcEndpoint endpoint = StartEndpoint();
        int count = 0;

        IEnumerable<Task> calls = Enumerable.Range(0, 20).Select(
            _ => endpoint.Call(
                async () =>
                {
                    for (int i = 0; i < 500; i++)
                    {
                        int previous = count;
                        Thread.SpinWait(10);
                        count = previous + 1;
                        await Task.Yield();
                    }
                }));
        await Task.WhenAll(calls).OrTimeout();

        Assert.Equal(10_000, count);
    }

    [Fact]
    public async Task ConfigureAwaitFalseLeavesTheMainThread()
    {
        await using TestingRpcEndpoint endpoint = StartEndpoint();
        var signal = new TaskCompletionSource();

        Task call = endpoint.Call(
            async () =>
            {
                await signal.Task.ConfigureAwait(false);
                endpoint.ValidateRunsInMainThread();
            });
        await endpoint.Flush().OrTimeout();
        signal.SetResult();

        await Assert.ThrowsAsync<InvalidOperationException>(() => call.OrTimeout());
    }

    [Fact]
    public async Task AnEndpointCanWaitForOthersAndForItself()
    {
        await using TestingRpcEndpoint endpoint = StartEndpoint();
        await using TestingRpcEndpoint other = StartEndpoint();

        int result = await endpoint.Call(
            async () =>
            {
                int fromOther = await other.Call(
                    async () =>
                    {
                        int back = await endpoint.Call(() => endpoint.IsRunning ? 1 : 0);
                        return other.IsRunning ? back + 10 : 0;
                    });
                return endpoint.IsRunning ? fromOther + 100 : 0;
            }).OrTimeout();

        Assert.Equal(111, result);
    }

    [Fact]
    public async Task ExceptionsOfAsyncVoidMethodsAreLogged()
    {
        await using TestingRpcEndpoint endpoint = StartEndpoint();
        using var loggerAuditing = new LoggerAuditing(typeof(LocalRpcServer), LogLevel.Error);
        var error = new InvalidOperationException("nobody waits for it");

        // The endpoint executes the start of the method, then the rest, and then it gets the exception
        endpoint.RunAsync(FailAsync);
        await endpoint.Flush().OrTimeout();
        await endpoint.Flush().OrTimeout();
        await endpoint.Flush().OrTimeout();

        LogEvent logEvent = Assert.Single(loggerAuditing.Events, logEvent => logEvent.Exception == error);
        Assert.Equal("Caught exception while executing runnable in main thread.", logEvent.Message);

        async void FailAsync()
        {
            await Task.Yield();
            throw error;
        }
    }

    /// <summary>Otherwise, whoever waits could block the endpoint.</summary>
    [Fact]
    public async Task WhoeverWaitsForAnEndpointDoesNotContinueInItsMainThread()
    {
        TestingRpcEndpoint endpoint = StartEndpoint();
        using var unblock = new ManualResetEventSlim();
        IScheduledExecutor executor = _rpcService.ScheduledExecutor;
        endpoint.RunAsync(unblock.WaitOrTimeout);

        Task<bool>[] isInThreadPool =
        [
            ContinueInSameThread(endpoint.Flush()),
            ContinueInSameThread(endpoint.Call(() => Task.CompletedTask)),
            ContinueInSameThread(endpoint.MainThreadExecutor.Schedule(() => { }, TimeSpan.Zero).Completion),
            ContinueInSameThread(executor.Schedule(unblock.WaitOrTimeout, TimeSpan.Zero).Completion),
            ContinueInSameThread(
                executor.ScheduleAtFixedRate(
                    () =>
                    {
                        unblock.WaitOrTimeout();
                        throw new InvalidOperationException("ends the periodic action");
                    },
                    TimeSpan.Zero,
                    TimeSpan.FromSeconds(1)).Completion),
            ContinueInSameThread(endpoint.TerminationFuture),
        ];
        unblock.Set();
        await Task.WhenAll(isInThreadPool[..^1]).OrTimeout();
        await endpoint.CloseAsync().OrTimeout();

        Assert.All(await Task.WhenAll(isInThreadPool).OrTimeout(), Assert.True);

        static Task<bool> ContinueInSameThread(Task task) => task.ContinueWith(
            _ => Thread.CurrentThread.IsThreadPoolThread,
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
    }

    // ------------------------------------------------------------------------
    //  After the end of the endpoint
    // ------------------------------------------------------------------------

    [Fact]
    public async Task AnEndpointWhoseStartHasFailedIsNotRunning()
    {
        var signal = new TaskCompletionSource();
        Task<bool>? isRunning = null;
        var endpoint = new TestingRpcEndpoint(_rpcService);
        endpoint.OnStartAction = () =>
        {
            isRunning = IsRunningAfter(signal.Task);
            throw new InvalidOperationException("cannot start");
        };

        endpoint.Start();
        await Assert.ThrowsAsync<RpcException>(() => endpoint.CloseAsync().OrTimeout());
        signal.SetResult();

        Assert.False(await isRunning!.OrTimeout());

        async Task<bool> IsRunningAfter(Task task)
        {
            await task;
            return endpoint.IsRunning;
        }
    }

    [Fact]
    public async Task AMethodIsCompletedAfterTheEndpointHasStopped()
    {
        await using TestingRpcEndpoint endpoint = StartEndpoint();
        var signal = new TaskCompletionSource();

        Task<bool> call = endpoint.Call(
            async () =>
            {
                await signal.Task;
                return endpoint.IsRunning;
            });
        endpoint.Stop();
        await Assert.ThrowsAsync<EndpointNotStartedException>(() => endpoint.Flush().OrTimeout());
        signal.SetResult();

        Assert.False(await call.OrTimeout());
    }

    [Fact]
    public async Task AMethodIsCompletedAfterTheEndpointHasTerminated()
    {
        TestingRpcEndpoint endpoint = StartEndpoint();
        var signal = new TaskCompletionSource();
        bool isReleased = false;

        Task<bool> call = endpoint.Call(
            async () =>
            {
                try
                {
                    await signal.Task;
                    return endpoint.IsRunning;
                }
                finally
                {
                    isReleased = true;
                }
            });
        await endpoint.CloseAsync().OrTimeout();
        Assert.False(call.IsCompleted);
        signal.SetResult();

        Assert.False(await call.OrTimeout());
        Assert.True(isReleased);
    }

    [Fact]
    public async Task MethodsAreCompletedAfterTheServiceHasClosed()
    {
        IRpcService rpcService = StartRpcService();
        TestingRpcEndpoint endpoint = StartEndpoint(rpcService);
        var signal = new TaskCompletionSource();
        var completed = new TaskCompletionSource();
        int count = 0;

        Task[] calls = Enumerable.Range(0, 10).Select(
            _ => endpoint.Call(
                async () =>
                {
                    await signal.Task;
                    for (int i = 0; i < 100; i++)
                    {
                        endpoint.ValidateRunsInMainThread();
                        int previous = count;
                        Thread.SpinWait(10);
                        count = previous + 1;
                        await Task.Yield();
                    }
                    if (count == 1000)
                    {
                        completed.SetResult();
                    }
                })).ToArray();
        await endpoint.Flush().OrTimeout();
        await rpcService.CloseAsync().OrTimeout();

        foreach (Task call in calls)
        {
            await Assert.ThrowsAsync<RecipientUnreachableException>(() => call.OrTimeout());
        }
        signal.SetResult();

        await completed.Task.OrTimeout();
    }

    [Fact]
    public async Task OnStopCanBeAsynchronous()
    {
        TestingRpcEndpoint endpoint = StartEndpoint();
        var signal = new TaskCompletionSource();
        var log = new List<string>();
        endpoint.OnStopFunction = async () =>
        {
            log.Add($"stopping, running: {endpoint.IsRunning}");
            await signal.Task;
            await endpoint.Call(() => log.Add("call to itself"));
            log.Add($"stopped, running: {endpoint.IsRunning}");
        };

        Task terminated = endpoint.CloseAsync();
        await endpoint.Call(() => log.Add("still answers")).OrTimeout();
        Assert.False(terminated.IsCompleted);
        signal.SetResult();
        await terminated.OrTimeout();

        Assert.Equal(
            ["stopping, running: True", "still answers", "call to itself", "stopped, running: False"], log);
        await Assert.ThrowsAsync<RecipientUnreachableException>(() => endpoint.Flush().OrTimeout());
    }

    // ------------------------------------------------------------------------
    //  Contexts
    // ------------------------------------------------------------------------

    [Fact]
    public async Task AnEndpointDoesNotSeeTheContextOfItsCaller()
    {
        var local = new AsyncLocal<string?> { Value = "caller" };
        IRpcService rpcService = StartRpcService();
        TestingRpcEndpoint endpoint = StartEndpoint(rpcService);

        Assert.Null(await endpoint.Call(() => local.Value).OrTimeout());
        Assert.Equal("caller", local.Value);

        // The code after an await still sees what the method has set, but the next call does not
        string? value = await endpoint.Call(
            async () =>
            {
                local.Value = "endpoint";
                await endpoint.Call(() => local.Value = "other call");
                await Task.Yield();
                return local.Value;
            }).OrTimeout();
        Assert.Equal("endpoint", value);
        Assert.Null(await endpoint.Call(() => local.Value).OrTimeout());

        await rpcService.CloseAsync().OrTimeout();
    }

    [Fact]
    public async Task TheContextOfACallEndsWithIt()
    {
        await using TestingRpcEndpoint endpoint = StartEndpoint();
        var local = new AsyncLocal<string?>();
        using var unblock = new ManualResetEventSlim();

        // The same thread executes both calls, one directly after the other
        endpoint.RunAsync(unblock.WaitOrTimeout);
        endpoint.RunAsync(() => local.Value = "of the first call");
        Task<string?> call = endpoint.Call(() => local.Value);
        unblock.Set();

        Assert.Null(await call.OrTimeout());
    }

    [Fact]
    public async Task TheSafetyNetOfATaskDoesNotCloseTheFilesOfAnEndpoint()
    {
        string file = System.IO.Path.GetTempFileName();
        try
        {
            IRpcService rpcService = StartRpcService();
            FileSystemSafetyNet.InitializeSafetyNetForThread();
            TestingRpcEndpoint endpoint;
            FSDataInputStream stream;
            try
            {
                // The threads of the service are created now
                endpoint = StartEndpoint(rpcService);
                stream = await endpoint.Call(
                    () =>
                    {
                        var path = new FlinkNet.Core.Fs.Path(file);
                        return path.GetFileSystem().Open(path);
                    }).OrTimeout();
            }
            finally
            {
                FileSystemSafetyNet.CloseSafetyNetAndGuardedResourcesForThread();
            }

            using (stream)
            {
                Assert.Equal(-1, stream.ReadByte()); // it is still open
            }
            await rpcService.CloseAsync().OrTimeout();
        }
        finally
        {
            File.Delete(file);
        }
    }

    [Fact]
    public async Task TheSynchronizationContextExecutesCallbacksInTheMainThread()
    {
        await using TestingRpcEndpoint endpoint = StartEndpoint();
        SynchronizationContext context =
            (await endpoint.Call(() => SynchronizationContext.Current).OrTimeout())!;
        var threads = new ConcurrentQueue<bool>();

        // From another thread, in the main thread, and with an exception
        await Task.Run(() => context.Send(_ => threads.Enqueue(endpoint.IsRunning), null)).OrTimeout();
        await endpoint.Call(
            () =>
            {
                context.Send(state => threads.Enqueue((bool)state! && endpoint.IsRunning), true);
                return 0;
            }).OrTimeout();
        var error = new InvalidOperationException("Sent");
        var exception = await Assert.ThrowsAsync<InvalidOperationException>(
            () => Task.Run(() => context.Send(_ => throw error, null)).OrTimeout());

        Assert.Equal([true, true], threads);
        Assert.Same(error, exception);
        Assert.Same(context, context.CreateCopy());
    }

    private static IRpcService StartRpcService() =>
        IRpcSystem.Load().LocalServiceBuilder(new Configuration()).CreateAndStart();

    private TestingRpcEndpoint StartEndpoint(IRpcService? rpcService = null)
    {
        var endpoint = new TestingRpcEndpoint(rpcService ?? _rpcService);
        endpoint.Start();
        return endpoint;
    }
}
