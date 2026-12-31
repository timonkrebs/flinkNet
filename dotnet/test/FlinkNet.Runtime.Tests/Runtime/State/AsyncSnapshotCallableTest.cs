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

using FlinkNet.Core.Fs;
using FlinkNet.Runtime.State;
using FlinkNet.Tests.TestUtils;
using Xunit;

namespace FlinkNet.Tests.Runtime.State;

/// <summary>Tests for <see cref="AsyncSnapshotCallable{T}"/>.</summary>
public sealed class AsyncSnapshotCallableTest : IDisposable
{
    private const string MethodCall = "CallInternal";
    private const string MethodLog = "LogAsyncSnapshotComplete";
    private const string MethodCleanup = "CleanupProvidedResources";
    private const string Success = "Success!";

    private readonly CloseableRegistry _ownerRegistry = new();
    private readonly TestBlockingCloseable _testProvidedResource = new();
    private readonly TestBlockingCloseable _testBlocker = new();
    private readonly TestAsyncSnapshotCallable _testAsyncSnapshotCallable;
    private readonly AsyncSnapshotCallable<string>.AsyncSnapshotTask _task;

    public AsyncSnapshotCallableTest()
    {
        _testAsyncSnapshotCallable = new TestAsyncSnapshotCallable(_testProvidedResource, _testBlocker);
        _task = _testAsyncSnapshotCallable.ToAsyncSnapshotFutureTask(_ownerRegistry);
        Assert.Equal(1, _ownerRegistry.NumberOfRegisteredCloseables);
    }

    public void Dispose()
    {
        Assert.True(_testProvidedResource.IsClosed);
        Assert.Equal(0, _ownerRegistry.NumberOfRegisteredCloseables);
    }

    [Fact]
    public async Task TestNormalRun()
    {
        TestThread runner = StartTask();
        _testBlocker.AwaitWaiter();
        _testBlocker.UnblockSuccessfully();
        runner.Sync();

        Assert.Equal(Success, await _task.Task);
        Assert.Equal([MethodCall, MethodLog, MethodCleanup], _testAsyncSnapshotCallable.InvocationOrder);
        Assert.True(_testBlocker.IsClosed);
    }

    [Fact]
    public async Task TestExceptionRun()
    {
        _testBlocker.IntroduceException();
        TestThread runner = StartTask();
        _testBlocker.AwaitWaiter();
        _testBlocker.UnblockSuccessfully();

        await Assert.ThrowsAsync<IOException>(() => _task.Task);
        runner.Sync();

        Assert.Equal([MethodCall, MethodCleanup], _testAsyncSnapshotCallable.InvocationOrder);
        Assert.True(_testBlocker.IsClosed);
    }

    /// <summary>In Java, the test unblocks the operation itself after the cancellation.</summary>
    [Fact]
    public async Task TestCancelRun()
    {
        TestThread runner = StartTask();
        _testBlocker.AwaitWaiter();
        Assert.True(_task.Cancel());

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => _task.Task);
        runner.Sync();

        Assert.Equal([MethodCall, MethodCleanup], _testAsyncSnapshotCallable.InvocationOrder);
        Assert.True(_testBlocker.IsClosed);
    }

    [Fact]
    public async Task TestCloseRun()
    {
        TestThread runner = StartTask();
        _testBlocker.AwaitWaiter();
        _ownerRegistry.Dispose();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => _task.Task);
        runner.Sync();

        Assert.Equal([MethodCall, MethodCleanup], _testAsyncSnapshotCallable.InvocationOrder);
        Assert.True(_testBlocker.IsClosed);
    }

    [Fact]
    public async Task TestCancelBeforeRun()
    {
        Assert.True(_task.Cancel());
        TestThread runner = StartTask();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => _task.Task);
        runner.Sync();

        Assert.Equal([MethodCleanup], _testAsyncSnapshotCallable.InvocationOrder);
    }

    /// <summary>Not in Java: a snapshot that is already complete cannot be cancelled, and the resources are
    /// only cleaned up once.</summary>
    [Fact]
    public async Task TestCancelAfterRun()
    {
        _testBlocker.UnblockSuccessfully();
        _task.Run();
        Assert.False(_task.Cancel());
        _task.Run();

        Assert.Equal(Success, await _task.Task);
        Assert.Equal([MethodCall, MethodLog, MethodCleanup], _testAsyncSnapshotCallable.InvocationOrder);
    }

    /// <summary>Not in Java: nobody gets the state of a snapshot that was cancelled when it was almost
    /// complete, so it is discarded.</summary>
    [Fact]
    public void TestCancelTooLate()
    {
        _task.Cancel();

        var state = new TestStateObject();
        var callable = new AlmostCompleteCallable(state);
        AsyncSnapshotCallable<TestStateObject>.AsyncSnapshotTask task =
            callable.ToAsyncSnapshotFutureTask(new CloseableRegistry());
        callable.OnComplete = () => Assert.True(task.Cancel());
        task.Run();

        Assert.True(task.Task.IsCanceled);
        Assert.Equal(1, state.NumDiscards);
    }

    /// <summary>Not in Java: a snapshot is cancelled, if the task is already closed when it starts.</summary>
    [Fact]
    public void TestStartAfterClose()
    {
        _ownerRegistry.Dispose();

        var providedResource = new TestBlockingCloseable();
        var callable = new TestAsyncSnapshotCallable(providedResource, _testBlocker);
        Assert.Throws<IOException>(() => callable.ToAsyncSnapshotFutureTask(_ownerRegistry));
        Assert.True(providedResource.IsClosed);
        Assert.Equal([MethodCleanup], callable.InvocationOrder);
    }

    /// <summary>Not in Java: what a snapshot leaves open is closed at its end.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void TestLeftoversAreClosed(bool fails)
    {
        _task.Cancel();

        var leftover = new TestBlockingCloseable();
        AsyncSnapshotCallable<string>.AsyncSnapshotTask task =
            new LeavingOpenCallable(leftover, fails).ToAsyncSnapshotFutureTask(new CloseableRegistry());
        Assert.False(leftover.IsClosed);
        task.Run();
        Assert.True(leftover.IsClosed);
        Assert.Equal(fails, task.Task.IsFaulted);
    }

    private sealed class LeavingOpenCallable(IDisposable resource, bool fails) : AsyncSnapshotCallable<string>
    {
        protected override string CallInternal()
        {
            SnapshotCloseableRegistry.RegisterCloseable(resource);
            return fails ? throw new IOException("expected") : Success;
        }

        protected override void CleanupProvidedResources()
        {
        }
    }

    private sealed class AlmostCompleteCallable(TestStateObject state)
        : AsyncSnapshotCallable<TestStateObject>
    {
        public Action? OnComplete { get; set; }

        protected override TestStateObject CallInternal() => state;

        protected override void CleanupProvidedResources() => OnComplete?.Invoke();
    }

    private sealed class TestStateObject : IStateObject
    {
        public int NumDiscards { get; private set; }

        public long StateSize => 1;

        public void DiscardState() => NumDiscards++;
    }

    private TestThread StartTask() => TestThread.Start(_task.Run);

    /// <summary>Test implementation of <see cref="AsyncSnapshotCallable{T}"/>.</summary>
    private sealed class TestAsyncSnapshotCallable(
        TestBlockingCloseable providedResource,
        TestBlockingCloseable blockingResource) : AsyncSnapshotCallable<string>
    {
        private readonly List<string> _invocationOrder = [];

        protected override string CallInternal()
        {
            AddInvocation(MethodCall);
            SnapshotCloseableRegistry.RegisterCloseable(blockingResource);
            try
            {
                blockingResource.SimulateBlockingOperation();
            }
            finally
            {
                if (SnapshotCloseableRegistry.UnregisterCloseable(blockingResource))
                {
                    blockingResource.Dispose();
                }
            }
            return Success;
        }

        protected override void CleanupProvidedResources()
        {
            AddInvocation(MethodCleanup);
            providedResource.Dispose();
        }

        protected override void LogAsyncSnapshotComplete(long startTime) => AddInvocation(MethodLog);

        public IReadOnlyList<string> InvocationOrder
        {
            get
            {
                lock (_invocationOrder)
                {
                    return [.. _invocationOrder];
                }
            }
        }

        private void AddInvocation(string invocation)
        {
            lock (_invocationOrder)
            {
                _invocationOrder.Add(invocation);
            }
        }
    }

    /// <summary>An operation that blocks until it is closed.</summary>
    private sealed class TestBlockingCloseable : IDisposable
    {
        private readonly ManualResetEventSlim _waiter = new();

        private readonly ManualResetEventSlim _blocker = new();

        private volatile bool _isClosed;

        private volatile bool _exceptionally;

        public bool IsClosed => _isClosed;

        public void SimulateBlockingOperation()
        {
            _waiter.Set();
            _blocker.Wait();
            if (_exceptionally)
            {
                throw new IOException("Closed in block");
            }
        }

        public void Dispose()
        {
            Assert.False(_isClosed);
            _isClosed = true;
            IntroduceException();
            _blocker.Set();
        }

        public void AwaitWaiter() => Assert.True(_waiter.Wait(TimeSpan.FromSeconds(30)));

        public void UnblockSuccessfully() => _blocker.Set();

        public void IntroduceException() => _exceptionally = true;
    }
}
