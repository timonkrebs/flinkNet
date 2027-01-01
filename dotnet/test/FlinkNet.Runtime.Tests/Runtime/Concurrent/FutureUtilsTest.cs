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

using FlinkNet.Runtime.Concurrent;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Util.Concurrent;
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

        TestInterruption.WhileItWaitsForContinuations(task, () =>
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

        TestInterruption.WhileItWaitsForContinuations(
            future.Task, () => FutureUtils.ThenRun(future.Task, () => runs++));
        Assert.Equal(0, runs);

        FutureUtils.Complete(future);
        Assert.Equal(1, runs);
    }

    /// <summary>The action runs in the current thread if the future is already completed.</summary>
    [Fact]
    public void TestInterruptionDoesNotReachAction()
    {
        bool? wasInterrupted = null;

        TestThread.Start(() =>
        {
            Interruption.Interrupt(Thread.CurrentThread);
            FutureUtils.ThenRun(Task.CompletedTask, () => wasInterrupted = Interruption.Clear());
            Assert.True(Interruption.Clear());
        }).Sync();

        Assert.False(wasInterrupted);
    }

    [Fact]
    public void TestInterruptionWhileFutureIsChecked()
    {
        var future = new TaskCompletionSource();

        TestInterruption.WhileItWaitsForContinuations(
            future.Task, () => FutureUtils.AssertNoException(future.Task));

        future.SetResult();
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

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TestThenRunWithFailedFuture(bool isCancelled)
    {
        int runs = 0;
        Task future = isCancelled
            ? Task.FromCanceled(new CancellationToken(canceled: true))
            : Task.FromException(new IOException("test"));

        Task result = FutureUtils.ThenRun(future, () => runs++);

        if (isCancelled)
        {
            await Assert.ThrowsAsync<TaskCanceledException>(() => result);
        }
        else
        {
            Assert.Equal("test", (await Assert.ThrowsAsync<IOException>(() => result)).Message);
        }
        Assert.Equal(0, runs);
    }

    [Fact]
    public void TestWhenComplete()
    {
        var failure = new IOException("test");
        var results = new List<Exception?>();

        Task[] futures =
        [
            FutureUtils.WhenComplete(Task.CompletedTask, results.Add),
            FutureUtils.WhenComplete(Task.FromException(failure), results.Add),
            FutureUtils.WhenComplete(Task.FromCanceled(new CancellationToken(canceled: true)), results.Add),
        ];

        Assert.All(futures, future => Assert.True(future.IsCompletedSuccessfully));
        Assert.Null(results[0]);
        Assert.Same(failure, results[1]);
        Assert.IsType<TaskCanceledException>(results[2]);
    }
}
