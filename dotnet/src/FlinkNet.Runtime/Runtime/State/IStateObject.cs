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

using System.Runtime.Serialization;

namespace FlinkNet.Runtime.State;

/// <summary>
/// Base of all handles that represent checkpointed state in some form. The object may hold the (small) state
/// directly, or contain a file path (state is in the file), or contain the metadata to access the state
/// stored in some external database.
///
/// <para>State objects define how to <see cref="DiscardState">discard state</see> and how to access the
/// <see cref="StateSize">size of the state</see>.</para>
///
/// <para>State Objects are transported via RPC between <i>JobManager</i> and <i>TaskManager</i> and must be
/// serializable to support that.</para>
///
/// <para>Some State Objects are stored in the checkpoint/savepoint metadata. For long-term compatibility,
/// they are not stored via an automatic serialization, but through custom serializers.</para>
/// </summary>
public interface IStateObject
{
    /// <summary>Discards the state referred to and solemnly owned by this handle, to free up resources in the
    /// persistent storage. This method is called when the state represented by this object will not be used
    /// anymore.</summary>
    void DiscardState();

    /// <summary>
    /// The size of the state in bytes. If the size is not known, this property should be <c>0</c>.
    ///
    /// <para>The values produced by this property are only used for informational purposes and for
    /// metrics/monitoring. If this property returns wrong values, the checkpoints and recovery will still
    /// behave correctly. However, efficiency may be impacted (wrong space pre-allocation) and functionality
    /// that depends on metrics (like monitoring) will be impacted.</para>
    ///
    /// <para>Note for implementors: This property should not perform any I/O operations while obtaining the
    /// state size (hence it does not declare throwing an <see cref="IOException"/>). Instead, the state size
    /// should be stored in the state object, or should be computable from the state stored in this object.
    /// The reason is that this property is called frequently by several parts of the checkpointing and
    /// issuing I/O requests from this property accumulates a heavy I/O load on the storage system at higher
    /// scale.</para>
    /// </summary>
    long StateSize { get; }

    /// <summary>Collects statistics about state size and location from the state object.</summary>
    /// <param name="collector">the statistics collector.</param>
    /// <remarks>In default implementation, just return the state size with unknown location.</remarks>
    void CollectSizeStats(StateObjectSizeStatsCollector collector) =>
        collector.Add(StateObjectLocation.Unknown, StateSize);
}

/// <summary>Enum for state locations.</summary>
public enum StateObjectLocation
{
    [EnumMember(Value = "LOCAL_MEMORY")]
    LocalMemory,

    [EnumMember(Value = "LOCAL_DISK")]
    LocalDisk,

    [EnumMember(Value = "REMOTE")]
    Remote,

    [EnumMember(Value = "UNKNOWN")]
    Unknown,
}

/// <summary>Collects statistics about state size and location from state objects.</summary>
public sealed class StateObjectSizeStatsCollector
{
    private readonly SortedDictionary<StateObjectLocation, long> _stats = [];

    /// <summary>The size of the state in each location.</summary>
    public IReadOnlyDictionary<StateObjectLocation, long> Stats => _stats;

    public void Add(StateObjectLocation key, long value) =>
        _stats[key] = _stats.GetValueOrDefault(key) + value;

    public override string ToString() =>
        "StateObjectSizeStatsCollector{stats={"
            + string.Join(", ", _stats.Select(entry => string.Create(null, $"{entry.Key}={entry.Value}")))
            + "}}";
}
