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
using System.Reflection;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Util.Concurrent;
using Xunit;

namespace FlinkNet.Tests.Util.Concurrent;

/// <summary>Tests for <see cref="Interruption"/>.</summary>
public class InterruptionTest
{
    [Fact]
    public void TestInterruptWaitingThread()
    {
        using var isRunning = new ManualResetEventSlim();
        var thread = TestThread.Start(() =>
        {
            isRunning.Set();
            Assert.Throws<ThreadInterruptedException>(() => Thread.Sleep(Timeout.Infinite));
        });
        isRunning.Wait();

        thread.Interrupt();

        thread.Sync();
    }

    /// <summary>A thread that is interrupted while it does not wait learns about it when it does.</summary>
    [Fact]
    public void TestInterruptIsThrownLater() => RunInThread(() =>
    {
        Interruption.Interrupt(Thread.CurrentThread);

        Assert.Throws<ThreadInterruptedException>(() => Thread.Sleep(1));
        Thread.Sleep(1);
    });

    [Fact]
    public void TestDelay()
    {
        using var isDelaying = new ManualResetEventSlim();
        using var isInterrupted = new ManualResetEventSlim();
        var thread = TestThread.Start(() =>
        {
            using (Interruption.Delay())
            {
                isDelaying.Set();
                isInterrupted.Wait();
                Thread.Sleep(1);
            }
            Assert.Throws<ThreadInterruptedException>(() => Thread.Sleep(1));
            Thread.Sleep(1);
        });
        isDelaying.Wait();

        thread.Interrupt();
        thread.Interrupt();
        isInterrupted.Set();

        thread.Sync();
    }

    /// <summary>An interruption from before is put off as well.</summary>
    [Fact]
    public void TestDelayEarlierInterruption() => RunInThread(() =>
    {
        Interruption.Interrupt(Thread.CurrentThread);

        using (Interruption.Delay())
        {
            Thread.Sleep(1);
        }

        Assert.Throws<ThreadInterruptedException>(() => Thread.Sleep(1));
        using (Interruption.Delay())
        {
            Thread.Sleep(1);
        }
        Thread.Sleep(1);
    });

    /// <summary>A function that catches an interruption can interrupt its thread again, without this
    /// class.</summary>
    [Fact]
    public void TestDelayInterruptionByFunction() => RunInThread(() =>
    {
        Interruption.Interrupt(Thread.CurrentThread);
        Assert.Throws<ThreadInterruptedException>(() => Thread.Sleep(1));
        Thread.CurrentThread.Interrupt();

        using (Interruption.Delay())
        {
            Thread.Sleep(1);
        }

        Assert.Throws<ThreadInterruptedException>(() => Thread.Sleep(1));
    });

    [Fact]
    public void TestNestedDelay() => RunInThread(() =>
    {
        using (Interruption.Delay())
        {
            using (Interruption.Delay())
            {
                Interruption.Interrupt(Thread.CurrentThread);
            }
            Thread.Sleep(1);
        }

        Assert.Throws<ThreadInterruptedException>(() => Thread.Sleep(1));
    });

    [Fact]
    public void TestRestore() => RunInThread(() =>
    {
        Interruption.Restore();
        Assert.Throws<ThreadInterruptedException>(() => Thread.Sleep(1));

        using (Interruption.Delay())
        {
            Interruption.Restore();
            Thread.Sleep(1);
        }
        Assert.Throws<ThreadInterruptedException>(() => Thread.Sleep(1));
    });

    [Fact]
    public void TestClear() => RunInThread(() =>
    {
        Assert.False(Interruption.Clear());
        Interruption.Interrupt(Thread.CurrentThread);

        Assert.True(Interruption.Clear());

        Assert.False(Interruption.Clear());
        Thread.Sleep(1);
    });

    /// <summary>A thread can be interrupted while it interrupts another one for the first time. This must not
    /// be taken for an interruption of the other thread.</summary>
    [Fact]
    public void TestInterruptionWhileOtherThreadIsInterrupted()
    {
        object states = typeof(Interruption)
            .GetField("States", BindingFlags.Static | BindingFlags.NonPublic)!.GetValue(null)!;
        object statesLock = states.GetType()
            .GetField("_lock", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(states)!;
        var other = new Thread(() => { });
        Thread? thread = null;
        TestThread testThread;
        lock (statesLock)
        {
            testThread = TestThread.Start(() =>
            {
                Volatile.Write(ref thread, Thread.CurrentThread);
                Interruption.Interrupt(other);

                using (Interruption.Delay())
                {
                    Thread.Sleep(1);
                }
                Assert.Throws<ThreadInterruptedException>(() => Thread.Sleep(1));
            });
            testThread.WaitUntilBlocked();
            Volatile.Read(ref thread)!.Interrupt();
            Thread.Sleep(5);
        }

        testThread.Sync();
    }

    /// <summary>Those who wait for a future learn about its completion, even if they start to wait and the
    /// thread is interrupted while it completes the future. Without the delay, .NET sometimes forgets
    /// them.</summary>
    [Fact]
    public void TestCompleteFutureWhileBeingInterrupted()
    {
        const int waitersPerThread = 50;
        long start = Stopwatch.GetTimestamp();
        while (Stopwatch.GetElapsedTime(start) < TimeSpan.FromSeconds(1.5))
        {
            var future = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            using var called = new CountdownEvent(2 * waitersPerThread);
            int numMissingThreads = 3;
            var completing = TestThread.Start(() =>
            {
                Wait();
                Meet();
                using (Interruption.Delay())
                {
                    future.SetResult();
                }
                Interruption.Clear();
            });
            var waiting = TestThread.Start(() =>
            {
                Meet();
                Wait();
            });
            Meet();
            completing.Interrupt();

            waiting.Sync();
            completing.Sync();
            Assert.True(called.Wait(TimeSpan.FromSeconds(10)), $"{called.CurrentCount} waiters were lost.");

            void Wait()
            {
                for (int i = 0; i < waitersPerThread; i++)
                {
                    future.Task.ContinueWith(
                        _ => called.Signal(),
                        CancellationToken.None,
                        TaskContinuationOptions.ExecuteSynchronously,
                        TaskScheduler.Default);
                }
            }

            // This is no Barrier, because the interruption must not be thrown while the thread waits for the
            // others.
            void Meet()
            {
                Interlocked.Decrement(ref numMissingThreads);
                while (Volatile.Read(ref numMissingThreads) > 0)
                {
                    Thread.SpinWait(1);
                }
            }
        }
    }

    /// <summary>The thread that interrupts another one may lose its processor in the middle of it. The other
    /// one has to wait for it, and this must not throw the interruption.</summary>
    [Fact]
    public void TestDelayWhileInterruptionIsInProgress() => RunInThread(() =>
    {
        Thread thread = Thread.CurrentThread;
        var state = new Interruption.State();
        bool isInterrupted = false;
        bool isOver = false;
        var interrupting = TestThread.Start(() => state.Interrupt(() =>
        {
            thread.Interrupt();
            Volatile.Write(ref isInterrupted, true);
            Thread.Sleep(50);
            Volatile.Write(ref isOver, true);
        }));
        while (!Volatile.Read(ref isInterrupted))
        {
            Thread.SpinWait(1);
        }

        state.Enter();
        Assert.True(Volatile.Read(ref isOver));
        Thread.Sleep(1);
        state.Exit();

        Assert.Throws<ThreadInterruptedException>(() => Thread.Sleep(1));
        interrupting.Sync();
    });

    /// <summary>Runs an action in a thread of its own, so that it cannot leave this one
    /// interrupted.</summary>
    private static void RunInThread(Action action) => TestThread.Start(action).Sync();
}
