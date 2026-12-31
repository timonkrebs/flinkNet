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

using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.State;

namespace FlinkNet.Runtime.Checkpoint;

/// <summary>
/// This class encapsulates state handles to the snapshots of all operator instances executed within one task.
/// A task can run multiple operator instances as a result of operator chaining, and all operator instances
/// from the chain can register their state under their operator id. Each operator instance is a physical
/// execution responsible for processing a partition of the data that goes through a logical operator. This
/// partitioning happens to parallelize execution of logical operators, e.g. distributing a map function.
///
/// <para>One instance of this class contains the information that one task will send to acknowledge a
/// checkpoint request by the checkpoint coordinator. Tasks run operator instances in parallel, so the union
/// of all <see cref="TaskStateSnapshot"/> that are collected by the checkpoint coordinator from all tasks
/// represent the whole state of a job at the time of the checkpoint.</para>
/// </summary>
public class TaskStateSnapshot : ICompositeStateHandle
{
    /// <summary>Mapping from an operator id to the state of one subtask of this operator.</summary>
    private readonly Dictionary<OperatorID, OperatorSubtaskState> _subtaskStatesByOperatorID;

    public TaskStateSnapshot(bool isTaskFinished = false)
        : this([], isTaskDeployedAsFinished: false, isTaskFinished)
    {
    }

    public TaskStateSnapshot(IReadOnlyDictionary<OperatorID, OperatorSubtaskState> subtaskStatesByOperatorID)
        : this(
            new Dictionary<OperatorID, OperatorSubtaskState>(subtaskStatesByOperatorID),
            isTaskDeployedAsFinished: false,
            isTaskFinished: false)
    {
    }

    private TaskStateSnapshot(
        Dictionary<OperatorID, OperatorSubtaskState> subtaskStatesByOperatorID,
        bool isTaskDeployedAsFinished,
        bool isTaskFinished)
    {
        _subtaskStatesByOperatorID = subtaskStatesByOperatorID;
        IsTaskDeployedAsFinished = isTaskDeployedAsFinished;
        IsTaskFinished = isTaskFinished;
    }

    /// <summary>The snapshot of a task whose operators were all finished in the restored
    /// checkpoint.</summary>
    public static TaskStateSnapshot FinishedOnRestore { get; } =
        new([], isTaskDeployedAsFinished: true, isTaskFinished: true);

    /// <summary>Whether all the operators of the task are already finished on restoring.</summary>
    public bool IsTaskDeployedAsFinished { get; }

    /// <summary>Whether all the operators of the task have called finished methods.</summary>
    public bool IsTaskFinished { get; }

    /// <summary>Returns the subtask state for the given operator id (or null if not contained).</summary>
    public OperatorSubtaskState? GetSubtaskStateByOperatorID(OperatorID operatorID) =>
        _subtaskStatesByOperatorID.GetValueOrDefault(operatorID);

    /// <summary>Maps the given operator id to the given subtask state. Returns the subtask state of a
    /// previous mapping, if such a mapping existed or null otherwise.</summary>
    public OperatorSubtaskState? PutSubtaskStateByOperatorID(
        OperatorID operatorID, OperatorSubtaskState state)
    {
        ArgumentNullException.ThrowIfNull(state);
        OperatorSubtaskState? previous = GetSubtaskStateByOperatorID(operatorID);
        _subtaskStatesByOperatorID[operatorID] = state;
        return previous;
    }

    /// <summary>All mappings from operator id to the corresponding subtask state.</summary>
    public IReadOnlyDictionary<OperatorID, OperatorSubtaskState> SubtaskStateMappings =>
        _subtaskStatesByOperatorID;

    /// <summary>True if at least one <see cref="OperatorSubtaskState"/> has state, or if all operators of the
    /// task were already finished on restoring.</summary>
    public bool HasState =>
        IsTaskDeployedAsFinished || _subtaskStatesByOperatorID.Values.Any(state => state.HasState);

    /// <inheritdoc/>
    public void DiscardState() =>
        StateUtil.BestEffortDiscardAllStateObjects(_subtaskStatesByOperatorID.Values);

    /// <inheritdoc/>
    public long StateSize => _subtaskStatesByOperatorID.Values.Sum(state => state.StateSize);

    /// <inheritdoc/>
    public void CollectSizeStats(StateObjectSizeStatsCollector collector)
    {
        foreach (IStateObject state in _subtaskStatesByOperatorID.Values)
        {
            state.CollectSizeStats(collector);
        }
    }

    /// <inheritdoc/>
    public long CheckpointedSize => _subtaskStatesByOperatorID.Values.Sum(state => state.CheckpointedSize);

    public override bool Equals(object? obj) =>
        obj is TaskStateSnapshot that
            && IsTaskDeployedAsFinished == that.IsTaskDeployedAsFinished
            && IsTaskFinished == that.IsTaskFinished
            && _subtaskStatesByOperatorID.Count == that._subtaskStatesByOperatorID.Count
            && _subtaskStatesByOperatorID.All(entry =>
                entry.Value.Equals(that.GetSubtaskStateByOperatorID(entry.Key)));

    public override int GetHashCode()
    {
        int hashCode = 0;
        foreach (KeyValuePair<OperatorID, OperatorSubtaskState> entry in _subtaskStatesByOperatorID)
        {
            // the order of the operators does not matter
            hashCode = unchecked(hashCode + HashCode.Combine(entry.Key, entry.Value));
        }
        return HashCode.Combine(hashCode, IsTaskDeployedAsFinished, IsTaskFinished);
    }

    public override string ToString() =>
        "TaskOperatorSubtaskStates{subtaskStatesByOperatorID={"
            + string.Join(", ", _subtaskStatesByOperatorID.Select(entry => $"{entry.Key}={entry.Value}"))
            + $"}}, isTaskDeployedAsFinished={IsTaskDeployedAsFinished}, isTaskFinished={IsTaskFinished}}}";
}
