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
using FlinkNet.Metrics;

namespace FlinkNet.Api.Connector.Source.Lib.Util;

/// <summary>
/// An <see cref="ISplitEnumerator{TSplit, TCheckpoint}"/> for iterator sources. Simply takes the pre-split
/// set of splits and assigns it first-come-first-serve.
///
/// <para>PORT NOTE: Java restricts the splits to those of iterator sources (<c>IteratorSourceSplit</c>). The
/// enumerator does not depend on this, and C# has no wildcards for the type of the elements.</para>
/// </summary>
/// <typeparam name="TSplit">The type of the splits used by the source.</typeparam>
[Public]
public class IteratorSourceEnumerator<TSplit>
    : ISplitEnumerator<TSplit, ICollection<TSplit>>, ISupportsBatchSnapshot
    where TSplit : ISourceSplit
{
    private readonly ISplitEnumeratorContext<TSplit> _context;
    private readonly Queue<TSplit> _remainingSplits;

    public IteratorSourceEnumerator(ISplitEnumeratorContext<TSplit> context, ICollection<TSplit> splits)
    {
        ArgumentNullException.ThrowIfNull(context);
        _context = context;
        _remainingSplits = new Queue<TSplit>(splits);
        _context.GetMetricGroup().SetUnassignedSplitsGauge(new UnassignedSplitsGauge(_remainingSplits));
    }

    // ------------------------------------------------------------------------

    /// <inheritdoc/>
    public virtual void Start()
    {
    }

    /// <inheritdoc/>
    public void Dispose()
    {
        Dispose(true);
        GC.SuppressFinalize(this);
    }

    /// <summary>Releases the resources of this enumerator. By default, there are none.</summary>
    protected virtual void Dispose(bool disposing)
    {
    }

    /// <inheritdoc/>
    public virtual void HandleSplitRequest(int subtaskId, string? requesterHostname)
    {
        if (_remainingSplits.TryDequeue(out TSplit? nextSplit))
        {
            _context.AssignSplit(nextSplit, subtaskId);
        }
        else
        {
            _context.SignalNoMoreSplits(subtaskId);
        }
    }

    /// <inheritdoc/>
    public virtual void AddSplitsBack(IList<TSplit> splits, int subtaskId)
    {
        foreach (TSplit split in splits)
        {
            _remainingSplits.Enqueue(split);
        }
    }

    /// <summary>
    /// Returns the splits that have not been assigned yet.
    ///
    /// <para>PORT NOTE: Java returns the queue itself, so the snapshot changes when a split is assigned
    /// later.</para>
    /// </summary>
    public virtual ICollection<TSplit> SnapshotState(long checkpointId) => _remainingSplits.ToArray();

    /// <inheritdoc/>
    public virtual void AddReader(int subtaskId)
    {
        // we don't assign any splits here, because this registration happens after first startup
        // and after each reader restart/recovery
        // we only want to assign splits once, initially, which we get by reacting to the readers explicit
        // split request
    }

    /// <inheritdoc/>
    public virtual void HandleSourceEvent(int subtaskId, ISourceEvent sourceEvent)
    {
    }

    /// <inheritdoc/>
    public virtual void NotifyCheckpointComplete(long checkpointId)
    {
    }

    /// <inheritdoc/>
    public virtual void NotifyCheckpointAborted(long checkpointId)
    {
    }

    private sealed class UnassignedSplitsGauge(Queue<TSplit> remainingSplits) : IGauge<long>
    {
        public long GetValue() => remainingSplits.Count;
    }
}
