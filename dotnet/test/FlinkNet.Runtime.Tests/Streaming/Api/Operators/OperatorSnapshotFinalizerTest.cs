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

using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Concurrent;
using FlinkNet.Runtime.State;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Tests.Runtime.Checkpoint;
using Xunit;

namespace FlinkNet.Tests.Streaming.Api.Operators;

/// <summary>Tests for <see cref="OperatorSnapshotFinalizer"/>.</summary>
public class OperatorSnapshotFinalizerTest
{
    /// <summary>Test that the runnable futures are executed and the result is correctly extracted.</summary>
    [Fact]
    public void TestRunAndExtract()
    {
        var random = new Random(0x42);
        SnapshotResult<IKeyedStateHandle> NewKeyedState() => SnapshotResult.WithLocalState(
            StateHandleDummyUtil.CreateNewKeyedStateHandle(new KeyGroupRange(0, 0)),
            StateHandleDummyUtil.CreateNewKeyedStateHandle(new KeyGroupRange(0, 0)));
        SnapshotResult<IOperatorStateHandle> NewOperatorState() => SnapshotResult.WithLocalState(
            StateHandleDummyUtil.CreateNewOperatorStateHandle(2, random),
            StateHandleDummyUtil.CreateNewOperatorStateHandle(2, random));

        SnapshotResult<IKeyedStateHandle> manKeyed = NewKeyedState();
        SnapshotResult<IKeyedStateHandle> rawKeyed = NewKeyedState();
        SnapshotResult<IOperatorStateHandle> manOper = NewOperatorState();
        SnapshotResult<IOperatorStateHandle> rawOper = NewOperatorState();
        var snapshotFutures = new OperatorSnapshotFutures
        {
            KeyedStateManagedFuture = new FutureTask<SnapshotResult<IKeyedStateHandle>>(() => manKeyed),
            KeyedStateRawFuture = new FutureTask<SnapshotResult<IKeyedStateHandle>>(() => rawKeyed),
            OperatorStateManagedFuture = new FutureTask<SnapshotResult<IOperatorStateHandle>>(() => manOper),
            OperatorStateRawFuture = new FutureTask<SnapshotResult<IOperatorStateHandle>>(() => rawOper),
        };
        Task[] futures =
        [
            snapshotFutures.KeyedStateManagedFuture.Task,
            snapshotFutures.KeyedStateRawFuture.Task,
            snapshotFutures.OperatorStateManagedFuture.Task,
            snapshotFutures.OperatorStateRawFuture.Task,
        ];
        Assert.All(futures, future => Assert.False(future.IsCompleted));

        OperatorSnapshotFinalizer finalizer = OperatorSnapshotFinalizer.Create(snapshotFutures);

        Assert.All(futures, future => Assert.True(future.IsCompletedSuccessfully));
        OperatorSubtaskState jobManagerState = finalizer.JobManagerOwnedState;
        Assert.Same(manKeyed.JobManagerOwnedSnapshot, Assert.Single(jobManagerState.ManagedKeyedState));
        Assert.Same(rawKeyed.JobManagerOwnedSnapshot, Assert.Single(jobManagerState.RawKeyedState));
        Assert.Same(manOper.JobManagerOwnedSnapshot, Assert.Single(jobManagerState.ManagedOperatorState));
        Assert.Same(rawOper.JobManagerOwnedSnapshot, Assert.Single(jobManagerState.RawOperatorState));

        OperatorSubtaskState localState = finalizer.TaskLocalState;
        Assert.Same(manKeyed.TaskLocalSnapshot, Assert.Single(localState.ManagedKeyedState));
        Assert.Same(rawKeyed.TaskLocalSnapshot, Assert.Single(localState.RawKeyedState));
        Assert.Same(manOper.TaskLocalSnapshot, Assert.Single(localState.ManagedOperatorState));
        Assert.Same(rawOper.TaskLocalSnapshot, Assert.Single(localState.RawOperatorState));
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestWithoutState()
    {
        OperatorSnapshotFinalizer finalizer =
            OperatorSnapshotFinalizer.Create(new OperatorSnapshotFutures());

        Assert.Equal(new OperatorSubtaskState(), finalizer.JobManagerOwnedState);
        Assert.False(finalizer.JobManagerOwnedState.HasState);
        Assert.False(finalizer.TaskLocalState.HasState);
    }

    /// <summary>Not in Java. The reason of a failure isn't wrapped.</summary>
    [Fact]
    public void TestFailure()
    {
        var futures = new OperatorSnapshotFutures
        {
            KeyedStateRawFuture = new FutureTask<SnapshotResult<IKeyedStateHandle>>(
                () => throw new IOException("expected")),
        };

        Assert.Equal(
            "expected",
            Assert.Throws<IOException>(() => OperatorSnapshotFinalizer.Create(futures)).Message);
    }
}
