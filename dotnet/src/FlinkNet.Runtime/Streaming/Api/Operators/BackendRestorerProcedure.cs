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

using System.Runtime.ExceptionServices;
using FlinkNet.Core.Fs;
using FlinkNet.Runtime.State;
using FlinkNet.Util;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Streaming.Api.Operators;

/// <summary>This class implements the logic that creates (and potentially restores) a state backend. The
/// restore logic considers multiple, prioritized options of snapshots to restore from, where all of the
/// options should recreate the same state for the backend. When we fail to restore from the snapshot with the
/// highest priority (typically the "fastest" to restore), we fallback to the next snapshot with the next
/// highest priority. We also take care of cleaning up from failed restore attempts. We only reattempt when
/// the problem occurs during the restore call and will only stop after all snapshot alternatives are
/// exhausted and all failed.</summary>
/// <typeparam name="TBackend">type of the restored backend.</typeparam>
/// <typeparam name="TState">type of the supplied snapshots from which the backend restores.</typeparam>
public class BackendRestorerProcedure<TBackend, TState>
    where TBackend : class, ICloseableBackend
    where TState : class, IStateObject
{
    private static readonly ILogger Log =
        FlinkLogging.CreateLogger(typeof(BackendRestorerProcedure<,>));

    /// <summary>Creates a backend with the given state.</summary>
    private readonly Func<IReadOnlyCollection<TState>, TBackend> _instanceSupplier;

    /// <summary>This registry is used so that recovery can participate in the task lifecycle, i.e. can be
    /// canceled.</summary>
    private readonly CloseableRegistry _backendCloseableRegistry;

    /// <summary>Description of this instance for logging.</summary>
    private readonly string _logDescription;

    /// <summary>Creates a new backend restorer using the given backend supplier and the closeable
    /// registry.</summary>
    /// <param name="instanceSupplier">factory function for new backend instances with the given
    /// state.</param>
    /// <param name="backendCloseableRegistry">registry to allow participation in task lifecycle, e.g. react
    /// to cancel.</param>
    /// <param name="logDescription">Description of this instance for logging.</param>
    public BackendRestorerProcedure(
        Func<IReadOnlyCollection<TState>, TBackend> instanceSupplier,
        CloseableRegistry backendCloseableRegistry,
        string logDescription)
    {
        ArgumentNullException.ThrowIfNull(instanceSupplier);
        ArgumentNullException.ThrowIfNull(backendCloseableRegistry);
        _instanceSupplier = instanceSupplier;
        _backendCloseableRegistry = backendCloseableRegistry;
        _logDescription = logDescription;
    }

    /// <summary>Creates a new state backend and restores it from the provided set of state snapshot
    /// alternatives.</summary>
    /// <param name="restoreOptions">list of prioritized state snapshot alternatives for recovery.</param>
    /// <param name="stats">collects the size of the state that was restored.</param>
    /// <returns>the created (and restored) state backend.</returns>
    /// <exception cref="FlinkException">if the backend could not be created or restored.</exception>
    public TBackend CreateAndRestore(
        IReadOnlyList<IReadOnlyCollection<TState>> restoreOptions, StateObjectSizeStatsCollector stats)
    {
        if (restoreOptions.Count == 0)
        {
            restoreOptions = [[]];
        }

        var collectedExceptions = new List<Exception>();
        for (int i = 0; i < restoreOptions.Count; i++)
        {
            IReadOnlyCollection<TState> restoreState = restoreOptions[i];
            if (restoreState.Count == 0)
            {
                Log.LogDebug("Creating {Description} with empty state.", _logDescription);
            }
            else if (Log.IsEnabled(LogLevel.Trace))
            {
                Log.LogTrace(
                    "Creating {Description} and restoring with state {State} from alternative "
                        + "({Alternative}/{Alternatives}).",
                    _logDescription,
                    restoreState,
                    i + 1,
                    restoreOptions.Count);
            }
            else
            {
                Log.LogDebug(
                    "Creating {Description} and restoring with state from alternative "
                        + "({Alternative}/{Alternatives}).",
                    _logDescription,
                    i + 1,
                    restoreOptions.Count);
            }

            try
            {
                TBackend successfullyRestored = AttemptCreateAndRestore(restoreState);
                // Obtain and report stats for the state objects used in our successful restore
                foreach (TState handle in restoreState)
                {
                    handle.CollectSizeStats(stats);
                }
                return successfullyRestored;
            }
            catch (Exception ex)
            {
                collectedExceptions.Add(ex);

                if (_backendCloseableRegistry.IsClosed)
                {
                    throw new FlinkException(
                        "Stopping restore attempts for already cancelled task.",
                        ToSingleException(collectedExceptions));
                }

                Log.LogWarning(
                    ex,
                    "Exception while restoring {Description} from alternative ({Alternative}/{Alternatives})"
                        + ", will retry while more alternatives are available.",
                    _logDescription,
                    i + 1,
                    restoreOptions.Count);
            }
        }

        throw new FlinkException(
            string.Create(
                null,
                $"Could not restore {_logDescription} from any of the {restoreOptions.Count} provided ")
                + "restore options.",
            ToSingleException(collectedExceptions));
    }

    private static Exception ToSingleException(List<Exception> exceptions) =>
        exceptions.Count == 1 ? exceptions[0] : new AggregateException(exceptions);

    private TBackend AttemptCreateAndRestore(IReadOnlyCollection<TState> restoreState)
    {
        // create a new backend with necessary initialization.
        TBackend backendInstance = _instanceSupplier(restoreState);

        try
        {
            // register the backend with the registry to participate in task lifecycle w.r.t. cancellation.
            _backendCloseableRegistry.RegisterBackend(backendInstance);
            return backendInstance;
        }
        catch (Exception ex)
        {
            // dispose the backend, e.g. to release native resources, if failed to register it into registry.
            ExceptionDispatchInfo.Throw(IOUtils.RunAfterFailure(ex, backendInstance.Dispose));
            throw;
        }
    }
}
