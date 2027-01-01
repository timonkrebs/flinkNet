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
using FlinkNet.Runtime.Concurrent;
using Xunit;

namespace FlinkNet.Tests.Runtime.Concurrent;

/// <summary>Tests for <see cref="WorkerThreadPool"/>. Not in Java, which uses its own pool.</summary>
public class WorkerThreadPoolTest
{
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(60);

    private readonly ConcurrentQueue<Exception> _exceptions = new();

    private WorkerThreadPool Create(int maxThreads, TimeSpan? idleTime = null) =>
        new("Test", maxThreads, idleTime ?? Limit, _exceptions.Enqueue);

    [Fact]
    public void TestRunsAsManyActionsAsAllowed()
    {
        WorkerThreadPool pool = Create(3);
        using var release = new ManualResetEventSlim();
        var running = new ConcurrentQueue<string>();
        using var allRunning = new CountdownEvent(3);
        using var allDone = new CountdownEvent(5);
        Assert.Equal(0, pool.NumThreads);

        for (int i = 0; i < 5; i++)
        {
            pool.Execute(() =>
            {
                running.Enqueue(Thread.CurrentThread.Name!);
                if (!allRunning.IsSet)
                {
                    allRunning.Signal();
                }

                release.Wait(Limit);
                allDone.Signal();
            });
        }

        Assert.True(allRunning.Wait(Limit));
        Assert.Equal(3, running.Count);
        Assert.Equal(3, pool.NumThreads);

        release.Set();
        Assert.True(allDone.Wait(Limit));
        Assert.Equal(3, pool.NumThreads);
        Assert.Equal(["Test-thread-1", "Test-thread-2", "Test-thread-3"], running.Distinct().Order());
        pool.ShutdownNow();
    }

    [Fact]
    public void TestKeepsOrder()
    {
        WorkerThreadPool pool = Create(1);
        var executed = new ConcurrentQueue<int>();
        using var done = new ManualResetEventSlim();

        for (int i = 0; i < 100; i++)
        {
            int number = i;
            pool.Execute(() => executed.Enqueue(number));
        }
        pool.Execute(done.Set);

        Assert.True(done.Wait(Limit));
        Assert.Equal(Enumerable.Range(0, 100), executed);
        pool.ShutdownNow();
    }

    [Fact]
    public void TestThreadIsReused()
    {
        WorkerThreadPool pool = Create(4);
        var names = new HashSet<string>();

        for (int i = 0; i < 20; i++)
        {
            using var done = new ManualResetEventSlim();
            pool.Execute(() =>
            {
                names.Add(Thread.CurrentThread.Name!);
                done.Set();
            });
            Assert.True(done.Wait(Limit));
        }

        // A thread that has just finished an action may not wait for the next one yet. If another one is
        // started because of this, the first one may still be faster.
        Assert.InRange(pool.NumThreads, names.Count, 4);
        pool.ShutdownNow();
    }

    [Fact]
    public void TestIdleThreadTakesNextAction()
    {
        WorkerThreadPool pool = Create(1);
        for (int i = 0; i < 3; i++)
        {
            using var done = new ManualResetEventSlim();
            bool isBackground = false;
            pool.Execute(() =>
            {
                isBackground = Thread.CurrentThread.IsBackground;
                done.Set();
            });

            Assert.True(done.Wait(Limit / 4));
            // otherwise, the process could not end
            Assert.True(isBackground);
            Thread.Sleep(10);
        }
        pool.ShutdownNow();
    }

    [Fact]
    public void TestThreadEndsWhenItHasNothingToDo()
    {
        WorkerThreadPool pool = Create(1, TimeSpan.FromMilliseconds(20));
        for (int i = 0; i < 3; i++)
        {
            using var done = new ManualResetEventSlim();
            pool.Execute(done.Set);
            Assert.True(done.Wait(Limit));
            Assert.True(SpinWait.SpinUntil(() => pool.NumThreads == 0, Limit));
        }
    }

    [Fact]
    public void TestExceptionsAreHandled()
    {
        WorkerThreadPool pool = Create(1);
        var exception = new IOException("expected");
        using var done = new ManualResetEventSlim();

        pool.Execute(() => throw exception);
        pool.Execute(done.Set);

        Assert.True(done.Wait(Limit));
        Assert.Same(exception, Assert.Single(_exceptions));
        Assert.Equal(1, pool.NumThreads);
        pool.ShutdownNow();
    }

    [Fact]
    public void TestShutdown()
    {
        WorkerThreadPool pool = Create(1);
        using var started = new ManualResetEventSlim();
        using var never = new ManualResetEventSlim();
        bool wasOtherExecuted = false;
        pool.Execute(() =>
        {
            started.Set();
            never.Wait(Limit);
        });
        pool.Execute(() => wasOtherExecuted = true);
        Assert.True(started.Wait(Limit));

        pool.ShutdownNow();

        // this is how the action was meant to end, so it is no failure
        Assert.True(SpinWait.SpinUntil(() => pool.NumThreads == 0, Limit));
        Assert.Empty(_exceptions);
        Assert.False(wasOtherExecuted);
        Assert.Throws<InvalidOperationException>(() => pool.Execute(() => { }));
    }

    [Fact]
    public void TestFailureAfterShutdown()
    {
        WorkerThreadPool pool = Create(1);
        var exception = new IOException("expected");
        using var started = new ManualResetEventSlim();
        pool.Execute(() =>
        {
            started.Set();
            try
            {
                Thread.Sleep(Timeout.Infinite);
            }
            catch (ThreadInterruptedException)
            {
                throw exception;
            }
        });
        Assert.True(started.Wait(Limit));

        pool.ShutdownNow();

        Assert.True(SpinWait.SpinUntil(() => pool.NumThreads == 0, Limit));
        Assert.Same(exception, Assert.Single(_exceptions));
    }

    /// <summary>If the pool has not interrupted it, an action must not end like this.</summary>
    [Fact]
    public void TestUnexpectedInterruption()
    {
        WorkerThreadPool pool = Create(1);
        using var done = new ManualResetEventSlim();

        pool.Execute(() =>
        {
            Thread.CurrentThread.Interrupt();
            Thread.Sleep(Timeout.Infinite);
        });
        pool.Execute(done.Set);

        Assert.True(done.Wait(Limit));
        Assert.IsType<ThreadInterruptedException>(Assert.Single(_exceptions));
        pool.ShutdownNow();
    }

    [Fact]
    public void TestShutdownEndsIdleThreads()
    {
        WorkerThreadPool pool = Create(1);
        using var done = new ManualResetEventSlim();
        pool.Execute(done.Set);
        Assert.True(done.Wait(Limit));

        pool.ShutdownNow();

        Assert.True(SpinWait.SpinUntil(() => pool.NumThreads == 0, Limit));
        Assert.Empty(_exceptions);
    }

    [Fact]
    public void TestInterruptionOfActionDoesNotReachNextOne()
    {
        WorkerThreadPool pool = Create(1);
        using var bothAdded = new ManualResetEventSlim();
        using var done = new ManualResetEventSlim();
        bool wasInterrupted = false;

        pool.Execute(() =>
        {
            bothAdded.Wait(Limit);
            Thread.CurrentThread.Interrupt();
        });
        pool.Execute(() =>
        {
            try
            {
                Thread.Sleep(1);
            }
            catch (ThreadInterruptedException)
            {
                wasInterrupted = true;
            }
            done.Set();
        });
        bothAdded.Set();

        Assert.True(done.Wait(Limit));
        Assert.False(wasInterrupted);
        pool.ShutdownNow();
    }

    [Fact]
    public void TestActionDoesNotSeeValuesOfCaller()
    {
        WorkerThreadPool pool = Create(1);
        var local = new AsyncLocal<string> { Value = "caller" };
        using var done = new ManualResetEventSlim();
        string? seen = "nothing";

        pool.Execute(() =>
        {
            seen = local.Value;
            done.Set();
        });

        Assert.True(done.Wait(Limit));
        Assert.Null(seen);
        pool.ShutdownNow();
    }
}
