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

public class SnapshotResultTest
{
    [Fact]
    public void DiscardState()
    {
        var jobManagerState = new DummyStateObject(1);
        var localState = new DummyStateObject(2);
        SnapshotResult.WithLocalState(jobManagerState, localState).DiscardState();
        Assert.Equal(1, jobManagerState.Discarded);
        Assert.Equal(1, localState.Discarded);

        // Not in Java
        SnapshotResult.Of(jobManagerState).DiscardState();
        Assert.Equal(2, jobManagerState.Discarded);
        SnapshotResult.Empty<DummyStateObject>().DiscardState();
    }

    [Fact]
    public void GetStateSize()
    {
        const long size = 42;
        Assert.Equal(
            size, SnapshotResult.WithLocalState(
                new DummyStateObject(size), new DummyStateObject(size)).StateSize);
        Assert.Equal(0, SnapshotResult.Empty<DummyStateObject>().StateSize);
        Assert.Same(SnapshotResult.Empty<DummyStateObject>(), SnapshotResult.Of<DummyStateObject>(null));
    }

    /// <summary>Not in Java: there is nothing to cancel if the result is known from the start.</summary>
    [Fact]
    public void TestDoneFuture()
    {
        var future = new DoneFuture<string>("result");
        Assert.True(future.Task.IsCompletedSuccessfully);
        Assert.False(future.Cancel());
        future.Run();
        Assert.Equal("result", FutureUtils.RunIfNotDoneAndGet(future));
    }

    /// <summary>Not in Java: a copy on the local disk alone is not enough, and the size is the one of the
    /// state that the JobManager has.</summary>
    [Fact]
    public void TestLocalState()
    {
        var exception = Assert.Throws<InvalidOperationException>(
            () => SnapshotResult.WithLocalState(null!, new DummyStateObject(1)));
        Assert.Equal(
            "Cannot report local state snapshot without corresponding remote state!", exception.Message);

        var jobManagerState = new DummyStateObject(1);
        var localState = new DummyStateObject(2);
        SnapshotResult<DummyStateObject> result = SnapshotResult.WithLocalState(jobManagerState, localState);
        Assert.Equal(1, result.StateSize);
        Assert.Same(jobManagerState, result.JobManagerOwnedSnapshot);
        Assert.Same(localState, result.TaskLocalSnapshot);
        Assert.Null(SnapshotResult.Of(jobManagerState).TaskLocalSnapshot);
        Assert.Null(SnapshotResult.Empty<DummyStateObject>().JobManagerOwnedSnapshot);
    }

    private sealed class DummyStateObject(long size) : IStateObject
    {
        public int Discarded { get; private set; }

        public void DiscardState() => Discarded++;

        public long StateSize => size;
    }
}
