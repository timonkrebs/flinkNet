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
using FlinkNet.Util;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Runtime.State;

/// <summary>Helpers for <see cref="IStateObject"/> related code.</summary>
public static class StateUtil
{
    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(StateUtil));

    /// <summary>Returns the size of a state object.</summary>
    /// <param name="handle">The handle to the retrieved state</param>
    public static long GetStateSize(IStateObject? handle) => handle?.StateSize ?? 0;

    /// <summary>Iterates through the passed state handles and calls DiscardState() on each handle that is not
    /// null. All occurring exceptions are suppressed and collected until the iteration is over and emitted as
    /// a single exception.</summary>
    /// <param name="handlesToDiscard">State handles to discard. Passed iterable is allowed to deliver null
    /// values.</param>
    public static void BestEffortDiscardAllStateObjects(IEnumerable<IStateObject?> handlesToDiscard) =>
        IOUtils.RunAll(handlesToDiscard.Select(handle => (Action)(() => handle?.DiscardState())));

    public static void DiscardStateObjectQuietly(IStateObject? stateObject)
    {
        try
        {
            stateObject?.DiscardState();
        }
        catch (Exception exception)
        {
            Log.LogWarning(exception, "Discard {StateObject} exception.", stateObject);
        }
    }

    /// <summary>Discards the given state future by first trying to cancel it. If this is not possible, then
    /// the state object contained in the future is calculated and afterwards discarded.</summary>
    /// <param name="stateFuture">to be discarded</param>
    /// <returns>the size of state before cancellation (if available)</returns>
    public static (long StateSize, long CheckpointedSize) DiscardStateFuture<T>(
        IRunnableFuture<T>? stateFuture)
        where T : class, IStateObject?
    {
        if (stateFuture is null || stateFuture.Cancel())
        {
            return (0, 0);
        }

        long stateSize = 0;
        long checkpointedSize = 0;
        try
        {
            // We attempt to get a result, in case the future completed before cancellation.
            if (FutureUtils.RunIfNotDoneAndGet(stateFuture) is { } stateObject)
            {
                stateSize = stateObject.StateSize;
                checkpointedSize = stateObject is ICompositeStateHandle compositeStateHandle
                    ? compositeStateHandle.CheckpointedSize
                    : stateSize;
                stateObject.DiscardState();
            }
        }
        catch (Exception e)
        {
            Log.LogDebug(
                e,
                "Cancelled execution of snapshot future runnable. Cancellation produced the following "
                    + "exception, which is expected an can be ignored.");
        }
        return (stateSize, checkpointedSize);
    }

    /// <summary>Creates an exception that signals that a state handle is of wrong type.</summary>
    /// <param name="expectedStateHandleType">expected type.</param>
    /// <param name="actualStateHandleType">actual type.</param>
    /// <returns>An exception that should be thrown.</returns>
    public static InvalidOperationException NewUnexpectedStateHandleException(
        Type expectedStateHandleType, Type actualStateHandleType) =>
        NewUnexpectedStateHandleException([expectedStateHandleType], actualStateHandleType);

    /// <summary>Creates an exception that signals that a state handle is of wrong type.</summary>
    /// <param name="expectedStateHandleTypes">expected types.</param>
    /// <param name="actualStateHandleType">actual type.</param>
    /// <returns>An exception that should be thrown.</returns>
    public static InvalidOperationException NewUnexpectedStateHandleException(
        Type[] expectedStateHandleTypes, Type actualStateHandleType) =>
        new("Unexpected state handle type, expected one of: "
            + string.Join<Type>(", ", expectedStateHandleTypes)
            + $", but found: {actualStateHandleType}. This can mostly happen when a different StateBackend "
            + "from the one that was used for taking a checkpoint/savepoint is used when restoring.");

    /// <summary>Checks that the checkpoint to restore is not compressed, which is not supported
    /// yet.</summary>
    internal static void CheckNotCompressed(bool isCompressed)
    {
        if (isCompressed)
        {
            throw new NotSupportedException("The state is compressed, which is not supported yet.");
        }
    }
}
