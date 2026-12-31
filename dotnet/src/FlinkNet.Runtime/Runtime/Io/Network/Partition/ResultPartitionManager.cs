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
using FlinkNet.Runtime.Shuffle;
using FlinkNet.Util.Concurrent;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Runtime.Io.Network.Partition;

/// <summary>The result partition manager keeps track of all currently produced/consumed partitions of a task
/// manager.</summary>
public class ResultPartitionManager : IResultPartitionProvider
{
    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(ResultPartitionManager));

    private readonly Dictionary<ResultPartitionID, ResultPartition> _registeredPartitions = new(16);

    private bool _isShutdown;

    public void RegisterResultPartition(ResultPartition partition)
    {
        using (Synchronized.On(_registeredPartitions))
        {
            if (_isShutdown)
            {
                throw new InvalidOperationException("Result partition manager already shut down.");
            }

            // PORT NOTE: Java replaces the registered partition before it throws the exception.
            if (!_registeredPartitions.TryAdd(partition.PartitionId, partition))
            {
                throw new InvalidOperationException("Result partition already registered.");
            }
        }

        Log.LogDebug("Registered {Partition}.", partition);
    }

    public IResultSubpartitionView CreateSubpartitionView(
        ResultPartitionID partitionId,
        ResultSubpartitionIndexSet subpartitionIndexSet,
        IBufferAvailabilityListener availabilityListener)
    {
        using (Synchronized.On(_registeredPartitions))
        {
            if (!_registeredPartitions.TryGetValue(partitionId, out ResultPartition? partition))
            {
                throw new PartitionNotFoundException(partitionId);
            }

            Log.LogDebug(
                "Requesting subpartitions {IndexSet} of {Partition}.", subpartitionIndexSet, partition);

            return partition.CreateSubpartitionView(subpartitionIndexSet, availabilityListener);
        }
    }

    public void ReleasePartition(ResultPartitionID partitionId, Exception? cause)
    {
        using (Synchronized.On(_registeredPartitions))
        {
            if (_registeredPartitions.Remove(partitionId, out ResultPartition? resultPartition))
            {
                resultPartition.Release(cause);
                LogRelease(partitionId);
            }
        }
    }

    public void Shutdown()
    {
        using (Synchronized.On(_registeredPartitions))
        {
            Log.LogDebug("Releasing {Count} partitions because of shutdown.", _registeredPartitions.Count);

            foreach (ResultPartition partition in _registeredPartitions.Values)
            {
                partition.Release();
            }

            _registeredPartitions.Clear();

            _isShutdown = true;

            Log.LogDebug("Successful shutdown.");
        }
    }

    // ------------------------------------------------------------------------
    // Notifications
    // ------------------------------------------------------------------------

    internal void OnConsumedPartition(ResultPartition partition)
    {
        Log.LogDebug("Received consume notification from {Partition}.", partition);

        using (Synchronized.On(_registeredPartitions))
        {
            // Release the partition if it was successfully removed
            if (_registeredPartitions.Remove(partition.PartitionId, out ResultPartition? previous)
                && previous == partition)
            {
                partition.Release();
                LogRelease(partition.PartitionId);
            }
        }
    }

    private static void LogRelease(ResultPartitionID partitionId) =>
        Log.LogDebug(
            "Released partition {PartitionId} produced by {ProducerId}.",
            partitionId.PartitionId,
            partitionId.ProducerId);

    /// <summary>
    /// Returns the partitions that are registered at the moment.
    ///
    /// <para>PORT NOTE: Java returns a view of the partitions, which changes with them, and which must not be
    /// read while another thread changes them.</para>
    /// </summary>
    public IReadOnlyCollection<ResultPartitionID> GetUnreleasedPartitions()
    {
        using (Synchronized.On(_registeredPartitions))
        {
            return [.. _registeredPartitions.Keys];
        }
    }

    /// <summary>Returns the metrics of a partition, or null if it is not registered.</summary>
    public IShuffleMetrics? GetMetricsOfPartition(ResultPartitionID partitionId)
    {
        using (Synchronized.On(_registeredPartitions))
        {
            return _registeredPartitions.TryGetValue(partitionId, out ResultPartition? partition)
                ? new DefaultShuffleMetrics(partition.ResultPartitionBytes.CreateSnapshot())
                : null;
        }
    }
}
