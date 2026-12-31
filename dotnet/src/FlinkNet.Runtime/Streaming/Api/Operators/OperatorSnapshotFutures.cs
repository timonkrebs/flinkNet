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
using FlinkNet.Util;

namespace FlinkNet.Streaming.Api.Operators;

/// <summary>
/// What an operator returns when it takes a snapshot of its state.
///
/// <para>PORT NOTE: the futures for the records that a barrier has overtaken are missing.</para>
/// </summary>
public class OperatorSnapshotFutures
{
    /// <summary>The keyed state of the state backend.</summary>
    public IRunnableFuture<SnapshotResult<IKeyedStateHandle>> KeyedStateManagedFuture { get; set; } =
        NoState<IKeyedStateHandle>.Future;

    /// <summary>The keyed state that the operator has written itself.</summary>
    public IRunnableFuture<SnapshotResult<IKeyedStateHandle>> KeyedStateRawFuture { get; set; } =
        NoState<IKeyedStateHandle>.Future;

    /// <summary>The operator state of the state backend.</summary>
    public IRunnableFuture<SnapshotResult<IOperatorStateHandle>> OperatorStateManagedFuture { get; set; } =
        NoState<IOperatorStateHandle>.Future;

    /// <summary>The operator state that the operator has written itself.</summary>
    public IRunnableFuture<SnapshotResult<IOperatorStateHandle>> OperatorStateRawFuture { get; set; } =
        NoState<IOperatorStateHandle>.Future;

    /// <summary>
    /// Cancels all futures, and discards the state that is already written.
    ///
    /// <para>PORT NOTE: Java mixes up the names of two futures in its error messages.</para>
    /// </summary>
    /// <returns>discarded state size (if available).</returns>
    /// <exception cref="FlinkRuntimeException">If a future cannot be cancelled.</exception>
    /// <exception cref="AggregateException">If several futures cannot be cancelled.</exception>
    public (long StateSize, long CheckpointedSize) Cancel()
    {
        long stateSize = 0;
        long checkpointedSize = 0;

        void CancelFuture<T>(IRunnableFuture<T> future, string description)
            where T : class, IStateObject
        {
            try
            {
                (long discardedSize, long discardedCheckpointedSize) = StateUtil.DiscardStateFuture(future);
                stateSize += discardedSize;
                checkpointedSize += discardedCheckpointedSize;
            }
            catch (Exception e)
            {
                throw new FlinkRuntimeException(
                    $"Could not properly cancel {description} state future", e);
            }
        }

        IOUtils.RunAll(
        [
            () => CancelFuture(OperatorStateRawFuture, "raw operator"),
            () => CancelFuture(OperatorStateManagedFuture, "managed operator"),
            () => CancelFuture(KeyedStateRawFuture, "raw keyed"),
            () => CancelFuture(KeyedStateManagedFuture, "managed keyed"),
        ]);
        return (stateSize, checkpointedSize);
    }

    private static class NoState<T>
        where T : class, IStateObject
    {
        public static readonly IRunnableFuture<SnapshotResult<T>> Future =
            new DoneFuture<SnapshotResult<T>>(SnapshotResult.Empty<T>());
    }
}
