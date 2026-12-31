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

using FlinkNet.Annotations;
using FlinkNet.Core.Fs;
using FlinkNet.Runtime.Concurrent;
using FlinkNet.Util;

namespace FlinkNet.Runtime.State;

/// <summary>This class is a default implementation for <see cref="IStateSnapshotContext"/>.</summary>
public class StateSnapshotContextSynchronousImpl : IStateSnapshotContext
{
    /// <summary>Factory for the checkpointing stream.</summary>
    private readonly ICheckpointStreamFactory? _streamFactory;

    /// <summary>Key group range for the operator that created this context. Only for keyed
    /// operators.</summary>
    private readonly KeyGroupRange _keyGroupRange;

    /// <summary>Registry for opened streams to participate in the lifecycle of the stream task. Hence, this
    /// registry should be obtained from and managed by the stream task.</summary>
    private readonly CloseableRegistry _closableRegistry;

    /// <summary>Output stream for the raw keyed state.</summary>
    private KeyedStateCheckpointOutputStream? _keyedStateCheckpointOutputStream;

    /// <summary>Output stream for the raw operator state.</summary>
    private OperatorStateCheckpointOutputStream? _operatorStateCheckpointOutputStream;

    private IRunnableFuture<SnapshotResult<IKeyedStateHandle>>? _keyedStateCheckpointClosingFuture;

    private IRunnableFuture<SnapshotResult<IOperatorStateHandle>>? _operatorStateCheckpointClosingFuture;

    [VisibleForTesting]
    public StateSnapshotContextSynchronousImpl(long checkpointId, long checkpointTimestamp)
    {
        CheckpointId = checkpointId;
        CheckpointTimestamp = checkpointTimestamp;
        _keyGroupRange = KeyGroupRange.EmptyKeyGroupRange;
        _closableRegistry = new CloseableRegistry();
    }

    /// <param name="checkpointId">Checkpoint id of the snapshot.</param>
    /// <param name="checkpointTimestamp">Checkpoint timestamp of the snapshot.</param>
    /// <param name="streamFactory">Factory for the checkpointing stream.</param>
    /// <param name="keyGroupRange">Key group range for the operator that created this context. It is empty
    /// for operators that are not keyed.</param>
    /// <param name="closableRegistry">The registry of the task for opened streams.</param>
    public StateSnapshotContextSynchronousImpl(
        long checkpointId,
        long checkpointTimestamp,
        ICheckpointStreamFactory streamFactory,
        KeyGroupRange keyGroupRange,
        CloseableRegistry closableRegistry)
    {
        ArgumentNullException.ThrowIfNull(streamFactory);
        ArgumentNullException.ThrowIfNull(keyGroupRange);
        ArgumentNullException.ThrowIfNull(closableRegistry);
        CheckpointId = checkpointId;
        CheckpointTimestamp = checkpointTimestamp;
        _streamFactory = streamFactory;
        _keyGroupRange = keyGroupRange;
        _closableRegistry = closableRegistry;
    }

    /// <inheritdoc/>
    public long CheckpointId { get; }

    /// <inheritdoc/>
    public long CheckpointTimestamp { get; }

    private CheckpointStateOutputStream OpenAndRegisterNewStream()
    {
        CheckpointStateOutputStream cout = (_streamFactory
            ?? throw new InvalidOperationException("This context has no factory for streams."))
            .CreateCheckpointStateOutputStream(CheckpointedStateScope.Exclusive);
        _closableRegistry.RegisterCloseable(cout);
        return cout;
    }

    /// <inheritdoc/>
    public KeyedStateCheckpointOutputStream GetRawKeyedOperatorStateOutput()
    {
        if (_keyedStateCheckpointOutputStream is null)
        {
            if (_keyGroupRange == KeyGroupRange.EmptyKeyGroupRange)
            {
                throw new InvalidOperationException("Not a keyed operator");
            }
            _keyedStateCheckpointOutputStream =
                new KeyedStateCheckpointOutputStream(OpenAndRegisterNewStream(), _keyGroupRange);
        }
        return _keyedStateCheckpointOutputStream;
    }

    /// <inheritdoc/>
    public OperatorStateCheckpointOutputStream GetRawOperatorStateOutput() =>
        _operatorStateCheckpointOutputStream ??=
            new OperatorStateCheckpointOutputStream(OpenAndRegisterNewStream());

    /// <summary>Returns the future that closes the stream for keyed state and delivers what was written. The
    /// operator must not write any longer.</summary>
    public IRunnableFuture<SnapshotResult<IKeyedStateHandle>> GetKeyedStateStreamFuture() =>
        _keyedStateCheckpointClosingFuture ??=
            CreateClosingFuture<IKeyedStateHandle, KeyGroupsStateHandle>(_keyedStateCheckpointOutputStream);

    /// <summary>Returns the future that closes the stream for operator state and delivers what was written.
    /// The operator must not write any longer.</summary>
    public IRunnableFuture<SnapshotResult<IOperatorStateHandle>> GetOperatorStateStreamFuture() =>
        _operatorStateCheckpointClosingFuture ??=
            CreateClosingFuture<IOperatorStateHandle, IOperatorStateHandle>(
                _operatorStateCheckpointOutputStream);

    private IRunnableFuture<SnapshotResult<TState>> CreateClosingFuture<TState, THandle>(
        NonClosingCheckpointOutputStream<THandle>? stream)
        where TState : class, IStateObject
        where THandle : class, TState, IStreamStateHandle =>
        stream is null
            ? new DoneFuture<SnapshotResult<TState>>(SnapshotResult.Empty<TState>())
            : new StreamCloserCallable<TState, THandle>(_closableRegistry, stream)
                .ToAsyncSnapshotFutureTask(_closableRegistry);

    /// <summary>Closes both streams without keeping what was written, and cancels their futures. This is for
    /// a snapshot that has failed.</summary>
    /// <exception cref="IOException">If closing a stream fails.</exception>
    /// <exception cref="AggregateException">If closing both streams fails.</exception>
    public void CloseExceptionally() => IOUtils.RunAll(
    [
        () => CloseAndUnregisterStream(_keyedStateCheckpointOutputStream, "keyed"),
        () => CloseAndUnregisterStream(_operatorStateCheckpointOutputStream, "operator"),
        () => _keyedStateCheckpointClosingFuture?.Cancel(),
        () => _operatorStateCheckpointClosingFuture?.Cancel(),
    ]);

    private void CloseAndUnregisterStream<T>(NonClosingCheckpointOutputStream<T>? stream, string kind)
        where T : class, IStreamStateHandle
    {
        try
        {
            if (stream is not null && _closableRegistry.UnregisterCloseable(stream.Delegate))
            {
                stream.Delegate.Dispose();
            }
        }
        catch (IOException e)
        {
            throw new IOException($"Could not close the raw {kind} state checkpoint output stream.", e);
        }
    }

    private sealed class StreamCloserCallable<TState, THandle>(
        CloseableRegistry closableRegistry, NonClosingCheckpointOutputStream<THandle> stream)
        : AsyncSnapshotCallable<SnapshotResult<TState>>
        where TState : class, IStateObject
        where THandle : class, TState, IStreamStateHandle
    {
        protected override SnapshotResult<TState> CallInternal()
        {
            if (!closableRegistry.UnregisterCloseable(stream.Delegate))
            {
                throw new IOException(
                    "Stream delegate appears to be closed, because it is no longer registered.");
            }
            return SnapshotResult.Of<TState>(stream.CloseAndGetHandle());
        }

        /// <summary>
        /// Closes the stream if the snapshot was cancelled before it has started.
        ///
        /// <para>PORT NOTE: Java closes the stream as if it was complete. Its file then stays forever, since
        /// nobody gets the handle.</para>
        /// </summary>
        protected override void CleanupProvidedResources()
        {
            if (closableRegistry.UnregisterCloseable(stream.Delegate))
            {
                stream.Delegate.Dispose();
            }
        }
    }
}
