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

using FlinkNet.Runtime.Rpc.Local;
using FlinkNet.Tests.TestUtils;
using Xunit;

namespace FlinkNet.Tests.Runtime.Rpc.Local;

/// <summary>Tests for the <see cref="RpcDispatcher"/>.</summary>
public class RpcDispatcherTest
{
    [Theory]
    [InlineData(1)]
    [InlineData(3)]
    public async Task ItHasNoMoreThreadsThanAllowed(int maxThreads)
    {
        var dispatcher = new RpcDispatcher("limited", maxThreads, ThreadPriority.Normal);
        using var unblock = new ManualResetEventSlim();
        using var allAreBusy = new CountdownEvent(maxThreads);
        var done = new TaskCompletionSource();
        int running = 0;
        int maxRunning = 0;
        int remaining = 2 * maxThreads;
        await Run(dispatcher);
        await Task.Delay(10); // so that a thread waits for work

        for (int i = 0; i < 2 * maxThreads; i++)
        {
            dispatcher.Execute(
                () =>
                {
                    int now = Interlocked.Increment(ref running);
                    if (now > Volatile.Read(ref maxRunning))
                    {
                        Volatile.Write(ref maxRunning, now);
                    }
                    if (!allAreBusy.IsSet)
                    {
                        allAreBusy.Signal();
                    }
                    unblock.WaitOrTimeout();
                    Interlocked.Decrement(ref running);
                    if (Interlocked.Decrement(ref remaining) == 0)
                    {
                        done.SetResult();
                    }
                });
        }
        Assert.True(allAreBusy.Wait(TimeSpan.FromSeconds(60)));
        await Task.Delay(20);
        Assert.Equal(maxThreads, Volatile.Read(ref running));
        unblock.Set();
        await done.Task.OrTimeout();

        Assert.InRange(maxRunning, 1, maxThreads);
        dispatcher.Close();
    }

    [Fact]
    public async Task IdleThreadsAreUsedAgain()
    {
        var dispatcher = new RpcDispatcher("reused", 10, ThreadPriority.Normal);
        var threads = new HashSet<string>();

        for (int i = 0; i < 50; i++)
        {
            threads.Add((await Run(dispatcher)).Name!);
            await Task.Delay(1);
        }

        Assert.InRange(threads.Count, 1, 3);
        Assert.Contains("reused-rpc-1", threads);
        dispatcher.Close();
    }

    [Theory]
    [InlineData(ThreadPriority.Lowest)]
    [InlineData(ThreadPriority.Highest)]
    public async Task TheThreadsRunInTheBackground(ThreadPriority priority)
    {
        var local = new AsyncLocal<string> { Value = "of the creator" };
        var dispatcher = new RpcDispatcher("background", 1, priority);
        string? value = "?";
        dispatcher.Execute(() => value = local.Value);
        Thread thread = await Run(dispatcher);

        Assert.Null(value);
        Assert.Equal("background-rpc-1", thread.Name);
        Assert.True(thread.IsBackground);
        Assert.False(thread.IsThreadPoolThread);
        Assert.Equal(priority, thread.Priority);
        dispatcher.Close();
    }

    [Fact]
    public async Task TheContextOfAnActionEndsWithIt()
    {
        var local = new AsyncLocal<string>();
        var dispatcher = new RpcDispatcher("contexts", 1, ThreadPriority.Normal);
        string? value = "?";
        SynchronizationContext? context = new();

        dispatcher.Execute(
            () =>
            {
                local.Value = "first";
                SynchronizationContext.SetSynchronizationContext(context);
                ExecutionContext.SuppressFlow();
            });
        dispatcher.Execute(
            () =>
            {
                value = local.Value;
                context = SynchronizationContext.Current;
                Assert.False(ExecutionContext.IsFlowSuppressed());
            });
        await Run(dispatcher);

        Assert.Null(value);
        Assert.Null(context);
        dispatcher.Close();
    }

    [Fact]
    public async Task ClosingEndsTheThreadsAfterTheirWork()
    {
        var dispatcher = new RpcDispatcher("closed", 1, ThreadPriority.Normal);
        using var unblock = new ManualResetEventSlim();
        var last = new TaskCompletionSource<Thread>();
        dispatcher.Execute(unblock.WaitOrTimeout);
        dispatcher.Execute(() => last.SetResult(Thread.CurrentThread));

        dispatcher.Close();
        unblock.Set();
        Thread thread = await last.Task.OrTimeout();
        Assert.Equal("closed-rpc-1", thread.Name);
        Assert.True(thread.Join(TimeSpan.FromSeconds(60)));

        // What still has to be done runs in the thread pool
        Assert.True((await Run(dispatcher)).IsThreadPoolThread);
    }

    [Fact]
    public async Task ClosingAlsoEndsIdleThreads()
    {
        var dispatcher = new RpcDispatcher("idle", 3, ThreadPriority.Normal);
        using var barrier = new Barrier(3);
        var threads = new TaskCompletionSource<Thread>[] { new(), new(), new() };
        foreach (TaskCompletionSource<Thread> thread in threads)
        {
            dispatcher.Execute(
                () =>
                {
                    barrier.SignalAndWait(TimeSpan.FromSeconds(60));
                    thread.SetResult(Thread.CurrentThread);
                });
        }
        Thread[] different = await Task.WhenAll(threads.Select(thread => thread.Task)).OrTimeout();
        Assert.Equal(3, different.Distinct().Count());
        await Task.Delay(10); // so that they wait for work

        dispatcher.Close();

        Assert.All(different, thread => Assert.True(thread.Join(TimeSpan.FromSeconds(60))));
    }

    private static Task<Thread> Run(RpcDispatcher dispatcher)
    {
        var thread = new TaskCompletionSource<Thread>(TaskCreationOptions.RunContinuationsAsynchronously);
        dispatcher.Execute(() => thread.SetResult(Thread.CurrentThread));
        return thread.Task.OrTimeout();
    }
}
