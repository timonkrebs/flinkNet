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
using Xunit;

namespace FlinkNet.Tests.Runtime.Concurrent;

/// <summary>Tests for <see cref="FutureTask{T}"/>, which is a class of Java itself.</summary>
public class FutureTaskTest
{
    [Fact]
    public async Task TestRunsOnlyOnce()
    {
        int calls = 0;
        var future = new CountingFutureTask(() => ++calls);
        Assert.False(future.Task.IsCompleted);
        future.Run();
        future.Run();
        Assert.Equal(1, await future.Task);
        Assert.Equal(1, calls);
        Assert.Equal(1, future.DoneCalls);

        // it is too late to cancel it
        Assert.False(future.Cancel());
        Assert.True(future.Task.IsCompletedSuccessfully);
        Assert.Equal(1, future.DoneCalls);
    }

    [Fact]
    public async Task TestFailure()
    {
        var future = new CountingFutureTask(() => throw new IOException("expected"));
        future.Run();
        IOException exception = await Assert.ThrowsAsync<IOException>(() => future.Task);
        Assert.Equal("expected", exception.Message);
        Assert.False(future.Cancel());
        Assert.Equal(1, future.DoneCalls);
    }

    [Fact]
    public void TestCancelBeforeRun()
    {
        int calls = 0;
        var future = new CountingFutureTask(() => ++calls);
        Assert.True(future.Cancel());
        Assert.False(future.Cancel());
        future.Run();
        Assert.True(future.Task.IsCanceled);
        Assert.Equal(0, calls);
        Assert.Equal(1, future.DoneCalls);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void TestCancelWhileRunning(bool fails)
    {
        using var started = new ManualResetEventSlim();
        using var continueRunning = new ManualResetEventSlim();
        var future = new CountingFutureTask(() =>
        {
            started.Set();
            continueRunning.Wait();
            return fails ? throw new IOException("not expected") : 1;
        });
        TestThread runner = TestThread.Start(future.Run);
        started.Wait();
        Assert.True(future.Cancel());
        Assert.True(future.Task.IsCanceled);
        Assert.Equal(1, future.DoneCalls);

        // the result is dropped
        continueRunning.Set();
        runner.Sync();
        Assert.True(future.Task.IsCanceled);
        Assert.Equal(1, future.DoneCalls);
    }

    private sealed class CountingFutureTask(Func<int> callable) : FutureTask<int>(callable)
    {
        private int _doneCalls;

        public int DoneCalls => _doneCalls;

        protected override void Done()
        {
            Assert.True(Task.IsCompleted);
            Interlocked.Increment(ref _doneCalls);
        }
    }
}
