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
using FlinkNet.Runtime.Concurrent;
using FlinkNet.Runtime.State;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Streaming.Api.Operators;

/// <summary>Tests for <see cref="StateSnapshotContextSynchronousImpl"/>.</summary>
public class StateSnapshotContextSynchronousImplTest
{
    private readonly RecordingStreamFactory _streamFactory = new();

    private readonly CloseableRegistry _closableRegistry = new();

    private readonly StateSnapshotContextSynchronousImpl _snapshotContext;

    public StateSnapshotContextSynchronousImplTest() =>
        _snapshotContext = new StateSnapshotContextSynchronousImpl(
            42, 4711, _streamFactory, new KeyGroupRange(0, 2), _closableRegistry);

    private void CreateStreams()
    {
        _snapshotContext.GetRawKeyedOperatorStateOutput();
        _snapshotContext.GetRawOperatorStateOutput();

        Assert.Equal(2, _streamFactory.Streams.Count);
        Assert.Equal(2, _closableRegistry.NumberOfRegisteredCloseables);
        Assert.All(_streamFactory.Streams, stream =>
        {
            Assert.Equal(CheckpointedStateScope.Exclusive, stream.Scope);
            Assert.True(_closableRegistry.IsCloseableRegistered(stream));
        });
    }

    [Fact]
    public void TestMetaData()
    {
        Assert.Equal(42, _snapshotContext.CheckpointId);
        Assert.Equal(4711, _snapshotContext.CheckpointTimestamp);
    }

    [Fact]
    public void TestCreateRawKeyedStateOutput()
    {
        KeyedStateCheckpointOutputStream stream = _snapshotContext.GetRawKeyedOperatorStateOutput();
        Assert.NotNull(stream);
        Assert.Same(stream, _snapshotContext.GetRawKeyedOperatorStateOutput());
    }

    [Fact]
    public void TestCreateRawOperatorStateOutput()
    {
        OperatorStateCheckpointOutputStream stream = _snapshotContext.GetRawOperatorStateOutput();
        Assert.NotNull(stream);
        Assert.Same(stream, _snapshotContext.GetRawOperatorStateOutput());
    }

    /// <summary>Tests that closing the StateSnapshotContextSynchronousImpl will also close the associated
    /// output streams.</summary>
    [Fact]
    public void TestStreamClosingWhenClosing()
    {
        CreateStreams();

        _snapshotContext.GetKeyedStateStreamFuture().Run();
        _snapshotContext.GetOperatorStateStreamFuture().Run();

        Assert.All(_streamFactory.Streams, stream => Assert.True(stream.IsCompleted));
        Assert.Equal(0, _closableRegistry.NumberOfRegisteredCloseables);
    }

    [Fact]
    public void TestStreamClosingExceptionally()
    {
        CreateStreams();

        _snapshotContext.CloseExceptionally();

        Assert.All(_streamFactory.Streams, stream => Assert.True(stream.IsDiscarded));
        Assert.Equal(0, _closableRegistry.NumberOfRegisteredCloseables);
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public async Task TestReturnsWrittenState()
    {
        KeyedStateCheckpointOutputStream keyed = _snapshotContext.GetRawKeyedOperatorStateOutput();
        keyed.StartNewKeyGroup(1);
        keyed.WriteByte(7);
        OperatorStateCheckpointOutputStream raw = _snapshotContext.GetRawOperatorStateOutput();
        raw.StartNewPartition();
        raw.Write([1, 2, 3]);

        IRunnableFuture<SnapshotResult<IKeyedStateHandle>> keyedFuture =
            _snapshotContext.GetKeyedStateStreamFuture();
        Assert.Same(keyedFuture, _snapshotContext.GetKeyedStateStreamFuture());
        keyedFuture.Run();
        _snapshotContext.GetOperatorStateStreamFuture().Run();

        var keyedHandle = (KeyGroupsStateHandle)(await keyedFuture.Task).JobManagerOwnedSnapshot!;
        Assert.Equal(new KeyGroupRange(0, 2), keyedHandle.KeyGroupRange);
        Assert.Equal(1, keyedHandle.StateSize);
        SnapshotResult<IOperatorStateHandle> operatorState =
            await _snapshotContext.GetOperatorStateStreamFuture().Task;
        Assert.Equal(3, operatorState.StateSize);
        Assert.Null(operatorState.TaskLocalSnapshot);
    }

    /// <summary>Not in Java. An operator that writes nothing has no stream.</summary>
    [Fact]
    public async Task TestNoStreams()
    {
        Assert.Same(
            SnapshotResult.Empty<IKeyedStateHandle>(),
            await _snapshotContext.GetKeyedStateStreamFuture().Task);
        Assert.Same(
            SnapshotResult.Empty<IOperatorStateHandle>(),
            await _snapshotContext.GetOperatorStateStreamFuture().Task);
        _snapshotContext.CloseExceptionally();
        Assert.Empty(_streamFactory.Streams);
    }

    /// <summary>Not in Java, which completes the streams of a cancelled snapshot. Nobody would delete their
    /// files then.</summary>
    [Fact]
    public void TestCancelledFutureDiscardsStream()
    {
        CreateStreams();

        Assert.True(_snapshotContext.GetKeyedStateStreamFuture().Cancel());
        Assert.True(_snapshotContext.GetOperatorStateStreamFuture().Cancel());

        Assert.All(_streamFactory.Streams, stream => Assert.True(stream.IsDiscarded));
        Assert.Equal(0, _closableRegistry.NumberOfRegisteredCloseables);
    }

    /// <summary>Not in Java, which completes the stream in this case as well.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void TestCancelWhileWaitingForALease(bool closeRegistry)
    {
        CreateStreams();
        OperatorStateCheckpointOutputStream stream = _snapshotContext.GetRawOperatorStateOutput();
        stream.WriteByte(1);
        using ResourceGuard.Lease lease = stream.AcquireLease();
        IRunnableFuture<SnapshotResult<IOperatorStateHandle>> future =
            _snapshotContext.GetOperatorStateStreamFuture();
        TestThread thread = TestThread.Start(future.Run);
        thread.WaitUntilWaiting();
        stream.WriteByte(2);

        if (closeRegistry)
        {
            _closableRegistry.Dispose();
        }
        else
        {
            Assert.True(future.Cancel());
        }

        // neither the thread nor the user code goes on
        thread.Sync();
        Assert.True(future.Task.IsCanceled);
        Assert.Throws<IOException>(() => stream.WriteByte(3));
        Assert.False(_streamFactory.Streams[1].IsCompleted);
        Assert.True(_streamFactory.Streams[1].IsDiscarded);
        Assert.False(_closableRegistry.IsCloseableRegistered(_streamFactory.Streams[1]));
    }

    /// <summary>Not in Java. Whoever cancels a snapshot doesn't wait until its file is complete.</summary>
    [Fact]
    public void TestCancelWhileCompletingTheStream()
    {
        CreateStreams();
        _snapshotContext.GetRawOperatorStateOutput().WriteByte(1);
        IRunnableFuture<SnapshotResult<IOperatorStateHandle>> future =
            _snapshotContext.GetOperatorStateStreamFuture();
        RecordingStreamFactory.RecordingStream stream = _streamFactory.Streams[1];
        stream.WhileCompleting = () => Assert.True(future.Cancel());

        future.Run();

        Assert.True(future.Task.IsCanceled);
        Assert.True(stream.IsCompleted);
        Assert.False(stream.IsDisposed);
    }

    /// <summary>Not in Java. If the task was cancelled in the meantime, its registry has already closed the
    /// streams.</summary>
    [Fact]
    public void TestClosedByRegistry()
    {
        CreateStreams();
        IRunnableFuture<SnapshotResult<IKeyedStateHandle>> future =
            _snapshotContext.GetKeyedStateStreamFuture();

        _closableRegistry.Dispose();
        future.Run();

        Assert.True(future.Task.IsCanceled);
        Assert.All(_streamFactory.Streams, stream => Assert.True(stream.IsDiscarded));
        Assert.Throws<IOException>(_snapshotContext.GetOperatorStateStreamFuture);
        _snapshotContext.CloseExceptionally();
    }

    /// <summary>Not in Java. The registry only lets one of them close a stream.</summary>
    [Fact]
    public async Task TestStreamThatIsNoLongerRegistered()
    {
        CreateStreams();
        IRunnableFuture<SnapshotResult<IKeyedStateHandle>> future =
            _snapshotContext.GetKeyedStateStreamFuture();
        Assert.True(_closableRegistry.UnregisterCloseable(_streamFactory.Streams[0]));

        future.Run();

        var exception = await Assert.ThrowsAsync<IOException>(() => future.Task);
        Assert.Equal(
            "Stream delegate appears to be closed, because it is no longer registered.", exception.Message);
        Assert.False(_streamFactory.Streams[0].IsCompleted);
    }

    /// <summary>Not in Java. The other stream is closed anyway.</summary>
    [Fact]
    public void TestFailureWhileClosing()
    {
        CreateStreams();
        var failure = new IOException("expected");
        _streamFactory.Streams[0].FailureWhileClosing = failure;

        var exception = Assert.Throws<IOException>(_snapshotContext.CloseExceptionally);

        Assert.Equal("Could not close the raw keyed state checkpoint output stream.", exception.Message);
        Assert.Same(failure, exception.InnerException);
        Assert.True(_streamFactory.Streams[1].IsDiscarded);
        Assert.Equal(0, _closableRegistry.NumberOfRegisteredCloseables);
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestOperatorWithoutKeys()
    {
        var context = new StateSnapshotContextSynchronousImpl(
            1, 2, _streamFactory, KeyGroupRange.EmptyKeyGroupRange, _closableRegistry);

        Assert.Equal(
            "Not a keyed operator",
            Assert.Throws<InvalidOperationException>(context.GetRawKeyedOperatorStateOutput).Message);
        Assert.Empty(_streamFactory.Streams);
    }
}
