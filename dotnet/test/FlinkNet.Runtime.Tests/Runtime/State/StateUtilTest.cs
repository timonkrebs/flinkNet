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
using FlinkNet.Runtime.State;
using Xunit;

namespace FlinkNet.Tests.Runtime.State;

/// <summary>Tests for <see cref="StateUtil"/>.</summary>
public class StateUtilTest
{
    [Fact]
    public void TestDiscardStateSize()
    {
        var stateObject = new TestStateObject(1234, 123);
        var completed = new FutureTask<TestStateObject>(() => stateObject);
        completed.Run();
        Assert.Equal((1234, 123), StateUtil.DiscardStateFuture(completed));
        Assert.True(stateObject.IsDiscarded);

        Assert.Equal((0, 0), StateUtil.DiscardStateFuture<TestStateObject>(null));

        // cancelled before it is started
        var notStarted = new FutureTask<TestStateObject>(() => stateObject);
        Assert.Equal((0, 0), StateUtil.DiscardStateFuture(notStarted));
        Assert.True(notStarted.Task.IsCanceled);

        var failed = new FutureTask<TestStateObject>(() => throw new InvalidOperationException("expected"));
        failed.Run();
        Assert.Equal((0, 0), StateUtil.DiscardStateFuture(failed));
    }

    /// <summary>Not in Java: a simple state object has only one size.</summary>
    [Fact]
    public void TestDiscardStateSizeOfSnapshotResult()
    {
        var stateObject = new TestStateObject(1234, 123);
        var completed = new FutureTask<SnapshotResult<TestStateObject>>(() => SnapshotResult.Of(stateObject));
        completed.Run();
        Assert.Equal((1234, 1234), StateUtil.DiscardStateFuture(completed));
        Assert.True(stateObject.IsDiscarded);
    }

    /// <summary>Not in Java: all state objects are discarded, even if this fails for some of them.</summary>
    [Fact]
    public void TestBestEffortDiscardAllStateObjects()
    {
        var first = new TestStateObject(1, 1);
        var last = new TestStateObject(1, 1);
        Assert.Throws<IOException>(() =>
            StateUtil.BestEffortDiscardAllStateObjects([first, null, new FailingStateObject(), last]));
        Assert.True(first.IsDiscarded);
        Assert.True(last.IsDiscarded);

        StateUtil.DiscardStateObjectQuietly(new FailingStateObject());
        StateUtil.DiscardStateObjectQuietly(null);
        var discarded = new TestStateObject(1, 1);
        StateUtil.DiscardStateObjectQuietly(discarded);
        Assert.True(discarded.IsDiscarded);

        Assert.Equal(0, StateUtil.GetStateSize(null));
        Assert.Equal(1234, StateUtil.GetStateSize(new TestStateObject(1234, 123)));
    }

    [Fact]
    public void UnexpectedStateExceptionForSingleExpectedType() =>
        Assert.Equal(
            "Unexpected state handle type, expected one of: FlinkNet.Runtime.State.KeyGroupsStateHandle, but "
                + "found: FlinkNet.Runtime.State.KeyGroupsStateHandle. This can mostly happen when a "
                + "different StateBackend from the one that was used for taking a checkpoint/savepoint is "
                + "used when restoring.",
            StateUtil.NewUnexpectedStateHandleException(
                typeof(KeyGroupsStateHandle), typeof(KeyGroupsStateHandle)).Message);

    [Fact]
    public void UnexpectedStateExceptionForMultipleExpectedTypes() =>
        Assert.Equal(
            "Unexpected state handle type, expected one of: FlinkNet.Runtime.State.KeyGroupsStateHandle, "
                + "FlinkNet.Runtime.State.KeyGroupsStateHandle, but found: "
                + "FlinkNet.Runtime.State.KeyGroupsStateHandle. This can mostly happen when a different "
                + "StateBackend from the one that was used for taking a checkpoint/savepoint is used when "
                + "restoring.",
            StateUtil.NewUnexpectedStateHandleException(
                [typeof(KeyGroupsStateHandle), typeof(KeyGroupsStateHandle)],
                typeof(KeyGroupsStateHandle)).Message);

    private sealed class TestStateObject(long size, long checkpointedSize) : ICompositeStateHandle
    {
        public bool IsDiscarded { get; private set; }

        public long StateSize => size;

        public long CheckpointedSize => checkpointedSize;

        public void DiscardState() => IsDiscarded = true;
    }

    private sealed class FailingStateObject : IStateObject
    {
        public long StateSize => 0;

        public void DiscardState() => throw new IOException("expected");
    }
}
