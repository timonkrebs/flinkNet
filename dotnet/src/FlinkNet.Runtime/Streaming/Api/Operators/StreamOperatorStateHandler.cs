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
using FlinkNet.Api.Common;
using FlinkNet.Api.Common.Functions;
using FlinkNet.Api.Common.State;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Core.Execution;
using FlinkNet.Core.Fs;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.State;
using FlinkNet.Util;

namespace FlinkNet.Streaming.Api.Operators;

/// <summary>Class encapsulating various state backend handling logic for stream operator
/// implementations.</summary>
[Internal]
public class StreamOperatorStateHandler : IDisposable
{
    private readonly CloseableRegistry _closeableRegistry;

    private readonly IStreamOperatorStateContext _context;

    /// <param name="context">The state of the operator.</param>
    /// <param name="executionConfig">Creates the serializers of descriptors that only contain a
    /// type.</param>
    /// <param name="closeableRegistry">The registry in which the backends and streams of the context are
    /// registered.</param>
    public StreamOperatorStateHandler(
        IStreamOperatorStateContext context,
        ExecutionConfig executionConfig,
        CloseableRegistry closeableRegistry)
    {
        _context = context;
        OperatorStateBackend = context.OperatorStateBackend;
        KeyedStateBackend = context.KeyedStateBackend;
        _closeableRegistry = closeableRegistry;

        if (KeyedStateBackend is not null)
        {
            KeyedStateStore = new DefaultKeyedStateStore(
                KeyedStateBackend, new ConfigSerializerFactory(executionConfig.SerializerConfig));
        }
    }

    /// <summary>Lets the operator create its state, and read what it has written itself.</summary>
    public void InitializeOperatorState(ICheckpointedStreamOperator streamOperator)
    {
        ICloseableIterable<KeyGroupStatePartitionStreamProvider> keyedStateInputs =
            _context.RawKeyedStateInputs;
        ICloseableIterable<StatePartitionStreamProvider> operatorStateInputs =
            _context.RawOperatorStateInputs;

        try
        {
            streamOperator.InitializeState(
                new StateInitializationContextImpl(
                    _context.RestoredCheckpointId,
                    OperatorStateBackend, // access to operator state backend
                    KeyedStateStore, // access to keyed state backend
                    keyedStateInputs, // access to keyed state stream
                    operatorStateInputs)); // access to operator state stream
        }
        finally
        {
            CloseFromRegistry(operatorStateInputs);
            CloseFromRegistry(keyedStateInputs);
        }
    }

    private void CloseFromRegistry(IDisposable closeable)
    {
        if (_closeableRegistry.UnregisterCloseable(closeable))
        {
            IOUtils.CloseQuietly(closeable);
        }
    }

    /// <summary>Releases the state backends.</summary>
    public void Dispose()
    {
        GC.SuppressFinalize(this);
        IOUtils.RunAll(
        [
            () => StreamTaskStateInitializerImpl.CloseAndDispose(KeyedStateBackend, _closeableRegistry),
            () => StreamTaskStateInitializerImpl.CloseAndDispose(OperatorStateBackend, _closeableRegistry),
        ]);
    }

    /// <summary>Starts a snapshot of the state of the operator.</summary>
    /// <param name="streamOperator">The operator can also write state itself.</param>
    /// <param name="timeServiceManager">The timers of the operator, or null if it is not keyed.</param>
    /// <param name="operatorName">The name for error messages.</param>
    /// <param name="checkpointId">The ID of the checkpoint.</param>
    /// <param name="timestamp">The timestamp of the checkpoint.</param>
    /// <param name="checkpointOptions">Options for how to perform this checkpoint.</param>
    /// <param name="factory">Opens the streams to which the state is written.</param>
    /// <param name="isUsingCustomRawKeyedState">Whether the operator writes keyed state itself.</param>
    /// <returns>The futures that write the state, which another thread can run.</returns>
    /// <exception cref="CheckpointException">If the snapshot has failed. Everything that was written so far
    /// is discarded then.</exception>
    public OperatorSnapshotFutures SnapshotState(
        ICheckpointedStreamOperator streamOperator,
        IInternalTimeServiceManager? timeServiceManager,
        string operatorName,
        long checkpointId,
        long timestamp,
        CheckpointOptions checkpointOptions,
        ICheckpointStreamFactory factory,
        bool isUsingCustomRawKeyedState)
    {
        KeyGroupRange keyGroupRange = KeyedStateBackend?.KeyGroupRange ?? KeyGroupRange.EmptyKeyGroupRange;

        var snapshotInProgress = new OperatorSnapshotFutures();

        var snapshotContext = new StateSnapshotContextSynchronousImpl(
            checkpointId, timestamp, factory, keyGroupRange, _closeableRegistry);

        SnapshotState(
            streamOperator,
            timeServiceManager,
            operatorName,
            checkpointId,
            timestamp,
            checkpointOptions,
            factory,
            snapshotInProgress,
            snapshotContext,
            isUsingCustomRawKeyedState);

        return snapshotInProgress;
    }

    [VisibleForTesting]
    internal void SnapshotState(
        ICheckpointedStreamOperator streamOperator,
        IInternalTimeServiceManager? timeServiceManager,
        string operatorName,
        long checkpointId,
        long timestamp,
        CheckpointOptions checkpointOptions,
        ICheckpointStreamFactory factory,
        OperatorSnapshotFutures snapshotInProgress,
        StateSnapshotContextSynchronousImpl snapshotContext,
        bool isUsingCustomRawKeyedState)
    {
        try
        {
            if (timeServiceManager is not null)
            {
                if (KeyedStateBackend is null)
                {
                    throw new InvalidOperationException(
                        "keyedStateBackend should be available with timeServiceManager");
                }

                if (KeyedStateBackend.RequiresLegacySynchronousTimerSnapshots(
                    checkpointOptions.CheckpointType))
                {
                    if (isUsingCustomRawKeyedState)
                    {
                        throw new InvalidOperationException(
                            "Attempting to snapshot timers to raw keyed state, but this operator has custom "
                                + "raw keyed state to write.");
                    }
                    timeServiceManager.SnapshotToRawKeyedState(
                        snapshotContext.GetRawKeyedOperatorStateOutput(), operatorName);
                }
            }
            streamOperator.SnapshotState(snapshotContext);

            snapshotInProgress.KeyedStateRawFuture = snapshotContext.GetKeyedStateStreamFuture();
            snapshotInProgress.OperatorStateRawFuture = snapshotContext.GetOperatorStateStreamFuture();

            snapshotInProgress.OperatorStateManagedFuture =
                OperatorStateBackend.Snapshot(checkpointId, timestamp, factory, checkpointOptions);

            if (KeyedStateBackend is not null)
            {
                snapshotInProgress.KeyedStateManagedFuture =
                    IsCanonicalSavepoint(checkpointOptions.CheckpointType)
                        ? PrepareCanonicalSavepoint(KeyedStateBackend, _closeableRegistry)
                            .Snapshot(checkpointId, timestamp, factory, checkpointOptions)
                        : KeyedStateBackend.Snapshot(checkpointId, timestamp, factory, checkpointOptions);
            }
        }
        catch (Exception snapshotException)
        {
            throw new CheckpointException(
                $"Could not complete snapshot {checkpointId} for operator {operatorName}.",
                CheckpointFailureReason.CheckpointDeclined,
                IOUtils.RunAfterFailure(
                    snapshotException,
                    () => snapshotInProgress.Cancel(),
                    snapshotContext.CloseExceptionally));
        }
    }

    private static bool IsCanonicalSavepoint(ISnapshotType snapshotType) =>
        snapshotType is SavepointType { FormatType: SavepointFormatType.Canonical };

    /// <summary>Returns the runner that writes the keyed state in the format that all state backends can
    /// read.</summary>
    internal static ISnapshotStrategyRunner<IKeyedStateHandle> PrepareCanonicalSavepoint(
        ICheckpointableKeyedStateBackend keyedStateBackend, CloseableRegistry closeableRegistry) =>
        keyedStateBackend.UntypedSavepoint().CreateRunner("Asynchronous full Savepoint", closeableRegistry);

    public void NotifyCheckpointComplete(long checkpointId) =>
        (KeyedStateBackend as ICheckpointListener)?.NotifyCheckpointComplete(checkpointId);

    public void NotifyCheckpointAborted(long checkpointId) =>
        (KeyedStateBackend as ICheckpointListener)?.NotifyCheckpointAborted(checkpointId);

    /// <summary>The serializer of the keys. It is null if we're not on a keyed stream.</summary>
    public TypeSerializer? KeySerializer => _context.KeySerializer;

    /// <summary>Backend for keyed state. It is null if we're not on a keyed stream.</summary>
    public ICheckpointableKeyedStateBackend? KeyedStateBackend { get; }

    public IOperatorStateBackend OperatorStateBackend { get; }

    /// <summary>Creates the keyed state of functions. It is null if we're not on a keyed stream.</summary>
    public DefaultKeyedStateStore? KeyedStateStore { get; }

    public TState GetOrCreateKeyedState<TNamespace, TState, TValue>(
        TypeSerializer<TNamespace> namespaceSerializer, StateDescriptor<TState, TValue> stateDescriptor)
        where TState : IState =>
        (KeyedStateBackend ?? throw NewNotKeyedException())
            .GetOrCreateKeyedState(namespaceSerializer, stateDescriptor);

    /// <summary>Creates a partitioned state handle, using the state backend configured for this
    /// task.</summary>
    /// <exception cref="InvalidOperationException">Thrown, if the operator is not keyed.</exception>
    public TState GetPartitionedState<TNamespace, TState, TValue>(
        TNamespace ns,
        TypeSerializer<TNamespace> namespaceSerializer,
        StateDescriptor<TState, TValue> stateDescriptor)
        where TState : IState =>
        (KeyedStateBackend ?? throw NewNotKeyedException())
            .GetPartitionedState(ns, namespaceSerializer, stateDescriptor);

    private static InvalidOperationException NewNotKeyedException() =>
        new("Cannot create partitioned state. The keyed state backend has not been set. This indicates that "
            + "the operator is not partitioned/keyed.");

    /// <summary>Sets the current key. This has no effect if the operator is not keyed.</summary>
    public void SetCurrentKey(object key)
    {
        try
        {
            KeyedStateBackend?.SetUntypedCurrentKey(key);
        }
        catch (Exception e)
        {
            throw NewKeyContextException(e);
        }
    }

    /// <summary>Sets the current key without boxing it. This has no effect if the operator is not
    /// keyed.</summary>
    internal void SetCurrentKey<TKey>(TKey key)
    {
        if (KeyedStateBackend is not IKeyedStateBackend<TKey> keyedStateBackend)
        {
            SetCurrentKey((object)key!);
            return;
        }

        try
        {
            keyedStateBackend.SetCurrentKey(key);
        }
        catch (Exception e)
        {
            throw NewKeyContextException(e);
        }
    }

    private static FlinkRuntimeException NewKeyContextException(Exception cause) =>
        new("Exception occurred while setting the current key context.", cause);

    /// <summary>The current key, or null if there is none.</summary>
    /// <exception cref="NotSupportedException">If the operator is not keyed.</exception>
    public object? CurrentKey =>
        KeyedStateBackend is not null
            ? KeyedStateBackend.UntypedCurrentKey
            : throw new NotSupportedException("Key can only be retrieved on KeyedStream.");
}

/// <summary>
/// Custom state handling hooks to be invoked by <see cref="StreamOperatorStateHandler"/>.
///
/// <para>In Java, this is <c>StreamOperatorStateHandler.CheckpointedStreamOperator</c>.</para>
/// </summary>
public interface ICheckpointedStreamOperator
{
    void InitializeState(IStateInitializationContext context);

    void SnapshotState(IStateSnapshotContext context);
}
