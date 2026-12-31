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
using FlinkNet.Runtime.State.Memory;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Streaming.Api.Operators;

/// <summary>Tests for <see cref="OperatorSnapshotFutures"/>.</summary>
public class OperatorSnapshotFuturesTest
{
    private static KeyGroupsStateHandle KeyedState(IStreamStateHandle handle) =>
        new(new KeyGroupRangeOffsets(0, 0), handle);

    private static OperatorStreamStateHandle OperatorState(IStreamStateHandle handle) =>
        new(new Dictionary<string, OperatorStateMetaInfo>(), handle);

    private static DoneFuture<SnapshotResult<T>> Done<T>(T handle)
        where T : class, IStateObject => new(SnapshotResult.Of(handle));

    [Fact]
    public void TestCancelReturnsStateSize()
    {
        var failed = new FutureTask<SnapshotResult<IOperatorStateHandle>>(
            () => throw new InvalidOperationException("expected"));
        failed.Run();
        var futures = new OperatorSnapshotFutures
        {
            KeyedStateManagedFuture =
                Done<IKeyedStateHandle>(KeyedState(new ByteStreamStateHandle("", new byte[123]))),
            KeyedStateRawFuture =
                Done<IKeyedStateHandle>(KeyedState(new ByteStreamStateHandle("", new byte[456]))),
            OperatorStateRawFuture = failed,
        };

        Assert.Equal((579, 579), futures.Cancel());
    }

    /// <summary>Tests that all runnable futures in an OperatorSnapshotResult are properly cancelled and if
    /// the StreamStateHandle result is retrievable that the state handle are discarded.</summary>
    [Fact]
    public void TestCancelAndCleanup()
    {
        new OperatorSnapshotFutures().Cancel();

        CountingStateHandle[] handles = [new(), new(), new(), new()];
        var keyedManaged = new TestFuture<IKeyedStateHandle>(KeyedState(handles[0]));
        var keyedRaw = new TestFuture<IKeyedStateHandle>(KeyedState(handles[1]));
        var operatorManaged = new TestFuture<IOperatorStateHandle>(OperatorState(handles[2]));
        var operatorRaw = new TestFuture<IOperatorStateHandle>(OperatorState(handles[3]));

        new OperatorSnapshotFutures
        {
            KeyedStateManagedFuture = keyedManaged,
            KeyedStateRawFuture = keyedRaw,
            OperatorStateManagedFuture = operatorManaged,
            OperatorStateRawFuture = operatorRaw,
        }.Cancel();

        Assert.Equal(1, keyedManaged.Cancelled);
        Assert.Equal(1, keyedRaw.Cancelled);
        Assert.Equal(1, operatorManaged.Cancelled);
        Assert.Equal(1, operatorRaw.Cancelled);
        Assert.All(handles, handle => Assert.Equal(1, handle.Discarded));
    }

    /// <summary>Not in Java, which names the wrong futures for keyed state.</summary>
    [Fact]
    public void TestFailuresNameTheFuture()
    {
        TestFuture<T> Fail<T>()
            where T : class, IStateObject =>
            new(null!) { OnCancel = () => throw new IOException("expected") };

        void Check(string message, OperatorSnapshotFutures futures)
        {
            var exception = Assert.Throws<FlinkRuntimeException>(() => futures.Cancel());
            Assert.Equal(message, exception.Message);
            Assert.IsType<IOException>(exception.InnerException);
        }

        Check(
            "Could not properly cancel managed keyed state future",
            new OperatorSnapshotFutures { KeyedStateManagedFuture = Fail<IKeyedStateHandle>() });
        Check(
            "Could not properly cancel raw keyed state future",
            new OperatorSnapshotFutures { KeyedStateRawFuture = Fail<IKeyedStateHandle>() });
        Check(
            "Could not properly cancel managed operator state future",
            new OperatorSnapshotFutures { OperatorStateManagedFuture = Fail<IOperatorStateHandle>() });
        Check(
            "Could not properly cancel raw operator state future",
            new OperatorSnapshotFutures { OperatorStateRawFuture = Fail<IOperatorStateHandle>() });

        // the others are cancelled nevertheless
        var other = new TestFuture<IKeyedStateHandle>(KeyedState(new CountingStateHandle()));
        var exception = Assert.Throws<AggregateException>(() => new OperatorSnapshotFutures
        {
            OperatorStateRawFuture = Fail<IOperatorStateHandle>(),
            OperatorStateManagedFuture = Fail<IOperatorStateHandle>(),
            KeyedStateManagedFuture = other,
        }.Cancel());
        Assert.Equal(2, exception.InnerExceptions.Count);
        Assert.Equal(1, other.Cancelled);
    }

    /// <summary>A result that is already complete when the future is cancelled.</summary>
    private sealed class TestFuture<T>(T handle) : IRunnableFuture<SnapshotResult<T>>
        where T : class, IStateObject
    {
        public Action? OnCancel { get; init; }

        public int Cancelled { get; private set; }

        public Task<SnapshotResult<T>> Task { get; } =
            System.Threading.Tasks.Task.FromResult(SnapshotResult.Of(handle));

        public void Run()
        {
        }

        public bool Cancel()
        {
            Cancelled++;
            OnCancel?.Invoke();
            return false;
        }
    }
}
