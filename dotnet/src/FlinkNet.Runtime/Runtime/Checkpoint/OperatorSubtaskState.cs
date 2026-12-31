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

using FlinkNet.Runtime.State;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Runtime.Checkpoint;

/// <summary>
/// This class encapsulates the state for one parallel instance of an operator. The complete state of a
/// (logical) operator (e.g. a flatmap operator) consists of the union of all
/// <see cref="OperatorSubtaskState"/>s from all parallel tasks that physically execute parallelized, physical
/// instances of the operator.
///
/// <para>Typically, we expect all collections in this class to be of size 0 or 1, because there is up to one
/// state handle produced per state type (e.g. managed-keyed, raw-operator, ...). In particular, this holds
/// when taking a snapshot. The purpose of having the state handles in collections is that this class is also
/// reused in restoring state. Under normal circumstances, the expected size of each collection is still 0 or
/// 1, except for scale-down. In scale-down, one operator subtask can become responsible for the state of
/// multiple previous subtasks. The collections can then store all the state handles that are relevant to
/// build up the new subtask state.</para>
///
/// <para>PORT NOTE: an object initializer and <c>with</c> take the place of Java's builder. The records that
/// a barrier has overtaken are missing (in Java, the input channel state and the result subpartition
/// state).</para>
/// </summary>
public sealed record OperatorSubtaskState : ICompositeStateHandle
{
    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(OperatorSubtaskState));

    /// <summary>Snapshot from the <see cref="IOperatorStateBackend"/>.</summary>
    public StateObjectCollection<IOperatorStateHandle> ManagedOperatorState { get; init; } =
        StateObjectCollection.Empty<IOperatorStateHandle>();

    /// <summary>Snapshot written using <see cref="OperatorStateCheckpointOutputStream"/>.</summary>
    public StateObjectCollection<IOperatorStateHandle> RawOperatorState { get; init; } =
        StateObjectCollection.Empty<IOperatorStateHandle>();

    /// <summary>Snapshot from <see cref="IKeyedStateBackend"/>.</summary>
    public StateObjectCollection<IKeyedStateHandle> ManagedKeyedState { get; init; } =
        StateObjectCollection.Empty<IKeyedStateHandle>();

    /// <summary>Snapshot written using <see cref="KeyedStateCheckpointOutputStream"/>.</summary>
    public StateObjectCollection<IKeyedStateHandle> RawKeyedState { get; init; } =
        StateObjectCollection.Empty<IKeyedStateHandle>();

    private IEnumerable<IStateObject> StateObjects =>
        [.. ManagedOperatorState, .. RawOperatorState, .. ManagedKeyedState, .. RawKeyedState];

    /// <inheritdoc/>
    public void DiscardState()
    {
        try
        {
            StateUtil.BestEffortDiscardAllStateObjects(StateObjects);
        }
        catch (Exception e)
        {
            Log.LogWarning(e, "Error while discarding operator states.");
        }
    }

    /// <inheritdoc/>
    public long StateSize =>
        ManagedOperatorState.StateSize
            + RawOperatorState.StateSize
            + ManagedKeyedState.StateSize
            + RawKeyedState.StateSize;

    /// <inheritdoc/>
    public long CheckpointedSize =>
        ManagedOperatorState.CheckpointedSize
            + RawOperatorState.CheckpointedSize
            + ManagedKeyedState.CheckpointedSize
            + RawKeyedState.CheckpointedSize;

    public bool HasState =>
        ManagedOperatorState.HasState
            || RawOperatorState.HasState
            || ManagedKeyedState.HasState
            || RawKeyedState.HasState;

    public override string ToString() =>
        $"SubtaskState{{operatorStateFromBackend={ManagedOperatorState}, "
            + $"operatorStateFromStream={RawOperatorState}, "
            + $"keyedStateFromBackend={ManagedKeyedState}, "
            + $"keyedStateFromStream={RawKeyedState}, "
            + string.Create(null, $"stateSize={StateSize}, checkpointedSize={CheckpointedSize}}}");
}
