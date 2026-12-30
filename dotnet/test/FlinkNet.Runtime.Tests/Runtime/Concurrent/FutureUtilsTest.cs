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

using System.Reflection;
using FlinkNet.Runtime.Concurrent;
using FlinkNet.Tests.TestUtils;
using Xunit;

namespace FlinkNet.Tests.Runtime.Concurrent;

/// <summary>Tests for the <see cref="FutureUtils"/>.</summary>
public class FutureUtilsTest
{
    [Fact]
    public async Task TestComplete()
    {
        var future = new TaskCompletionSource();
        var futureWithResult = new TaskCompletionSource<int>();
        var failedFuture = new TaskCompletionSource<int>();

        // the second call has no effect, as in Java
        for (int i = 0; i < 2; i++)
        {
            FutureUtils.Complete(future);
            FutureUtils.Complete(futureWithResult, i);
            FutureUtils.CompleteExceptionally(failedFuture, new IOException($"{i}"));
        }
        FutureUtils.Complete(null);

        Assert.True(future.Task.IsCompletedSuccessfully);
        Assert.Equal(0, await futureWithResult.Task);
        Assert.Equal("0", Assert.IsType<IOException>(failedFuture.Task.Exception!.InnerException).Message);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(2)]
    public void TestInterruptionDoesNotReachThreadThatCompletesFuture(int kind)
    {
        var future = new TaskCompletionSource();
        var futureWithResult = new TaskCompletionSource<int>();
        Task task = kind == 0 ? future.Task : futureWithResult.Task;

        InterruptWhileItWaitsForContinuations(task, () =>
        {
            switch (kind)
            {
                case 0:
                    FutureUtils.Complete(future);
                    break;
                case 1:
                    FutureUtils.Complete(futureWithResult, 1);
                    break;
                default:
                    FutureUtils.CompleteExceptionally(futureWithResult, new IOException());
                    break;
            }
        });

        Assert.True(task.IsCompleted);
        Assert.Equal(kind == 2, task.IsFaulted);
    }

    [Fact]
    public void TestInterruptionDoesNotKeepActionFromBeingRegistered()
    {
        var future = new TaskCompletionSource();
        int runs = 0;

        InterruptWhileItWaitsForContinuations(
            future.Task, () => FutureUtils.ThenRun(future.Task, () => runs++));
        Assert.Equal(0, runs);

        FutureUtils.Complete(future);
        Assert.Equal(1, runs);
    }

    [Fact]
    public void TestThenRunWithCompletedFuture()
    {
        int threadId = 0;

        Task result = FutureUtils.ThenRun(
            Task.CompletedTask, () => threadId = Environment.CurrentManagedThreadId);

        Assert.True(result.IsCompletedSuccessfully);
        Assert.Equal(Environment.CurrentManagedThreadId, threadId);
    }

    /// <summary>
    /// Runs an action that needs the lock with which <see cref="Task"/> protects its continuations, and
    /// interrupts it while it waits for this lock.
    /// </summary>
    private static void InterruptWhileItWaitsForContinuations(Task future, Action action)
    {
        // there is a list, and so a lock, as soon as there are several continuations
        for (int i = 0; i < 2; i++)
        {
            future.ContinueWith(_ => { }, TaskScheduler.Default);
        }
        object continuations = Assert.IsType<List<object>>(
            typeof(Task).GetField("m_continuationObject", BindingFlags.Instance | BindingFlags.NonPublic)!
                .GetValue(future));

        bool isInterruptedAfterwards = false;
        TestThread thread;
        lock (continuations)
        {
            thread = TestThread.Start(() =>
            {
                action();

                // the interruption takes effect as soon as the thread waits for something else
                isInterruptedAfterwards =
                    Record.Exception(() => Thread.Sleep(60_000)) is ThreadInterruptedException;
            });
            thread.WaitUntilWaiting();
            thread.Interrupt();
            Thread.Sleep(5);
        }

        thread.Sync();
        Assert.True(isInterruptedAfterwards);
    }
}
