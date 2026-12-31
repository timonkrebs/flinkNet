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

using System.Diagnostics.CodeAnalysis;
using FlinkNet.Annotations;
using FlinkNet.Runtime.State;

namespace FlinkNet.Runtime.Checkpoint;

/// <summary>
/// This class is a wrapper over multiple alternative <see cref="OperatorSubtaskState"/> that are (partial)
/// substitutes for each other and imposes a priority ordering over all alternatives for the different states
/// which define an order in which the operator should attempt to restore the state from them. One
/// OperatorSubtaskState is considered as the "ground truth" about which state should be represented.
/// Alternatives may be complete or partial substitutes for the "ground truth" with a higher priority (if they
/// had a lower alternative, they would not really be alternatives). Substitution is determined on a
/// per-sub-state basis.
/// </summary>
[Internal]
public sealed class PrioritizedOperatorSubtaskState
{
    private PrioritizedOperatorSubtaskState(
        IReadOnlyList<StateObjectCollection<IKeyedStateHandle>> prioritizedManagedKeyedState,
        IReadOnlyList<StateObjectCollection<IKeyedStateHandle>> prioritizedRawKeyedState,
        IReadOnlyList<StateObjectCollection<IOperatorStateHandle>> prioritizedManagedOperatorState,
        IReadOnlyList<StateObjectCollection<IOperatorStateHandle>> prioritizedRawOperatorState,
        long? restoredCheckpointId)
    {
        PrioritizedManagedKeyedState = prioritizedManagedKeyedState;
        PrioritizedRawKeyedState = prioritizedRawKeyedState;
        PrioritizedManagedOperatorState = prioritizedManagedOperatorState;
        PrioritizedRawOperatorState = prioritizedRawOperatorState;
        RestoredCheckpointId = restoredCheckpointId;
    }

    /// <summary>
    /// Finds out what an operator can restore.
    ///
    /// <para>In Java, this is <c>PrioritizedOperatorSubtaskState.Builder</c>.</para>
    /// </summary>
    /// <param name="jobManagerState">Ground truth of state, provided by job manager.</param>
    /// <param name="alternativesByPriority">(Local) alternatives to the job manager state.</param>
    /// <param name="restoredCheckpointId">Checkpoint id of the restored checkpoint or null if not
    /// restored.</param>
    public static PrioritizedOperatorSubtaskState Create(
        OperatorSubtaskState jobManagerState,
        IReadOnlyList<OperatorSubtaskState?> alternativesByPriority,
        long? restoredCheckpointId = null)
    {
        ArgumentNullException.ThrowIfNull(jobManagerState);
        ArgumentNullException.ThrowIfNull(alternativesByPriority);
        OperatorSubtaskState[] alternatives = alternativesByPriority.OfType<OperatorSubtaskState>().ToArray();

        // Key-groups should match.
        IReadOnlyList<StateObjectCollection<IKeyedStateHandle>> ComputeKeyed(
            Func<OperatorSubtaskState, StateObjectCollection<IKeyedStateHandle>> getState) =>
            ComputePrioritizedAlternatives(
                getState(jobManagerState), alternatives.Select(getState), handle => handle.KeyGroupRange);

        // State meta data should match.
        IReadOnlyList<StateObjectCollection<IOperatorStateHandle>> ResolveOperator(
            Func<OperatorSubtaskState, StateObjectCollection<IOperatorStateHandle>> getState) =>
            ResolvePrioritizedAlternatives(
                getState(jobManagerState), alternatives.Select(getState), HaveSamePartitions);

        return new PrioritizedOperatorSubtaskState(
            ComputeKeyed(state => state.ManagedKeyedState),
            ComputeKeyed(state => state.RawKeyedState),
            ResolveOperator(state => state.ManagedOperatorState),
            ResolveOperator(state => state.RawOperatorState),
            restoredCheckpointId);
    }

    /// <summary>The instance for an empty, not-restored operator state.</summary>
    public static PrioritizedOperatorSubtaskState EmptyNotRestored { get; } =
        Create(new OperatorSubtaskState(), []);

    /// <summary>Returns the state of an operator that participated in a checkpoint, but did not have any
    /// state in it.</summary>
    public static PrioritizedOperatorSubtaskState Empty(long restoredCheckpointId) =>
        Create(new OperatorSubtaskState(), [], restoredCheckpointId);

    /// <summary>All alternative snapshots to restore the managed operator state, in the order in which we
    /// should attempt to restore.</summary>
    public IReadOnlyList<StateObjectCollection<IOperatorStateHandle>> PrioritizedManagedOperatorState { get; }

    /// <summary>All alternative snapshots to restore the raw operator state, in the order in which we should
    /// attempt to restore.</summary>
    public IReadOnlyList<StateObjectCollection<IOperatorStateHandle>> PrioritizedRawOperatorState { get; }

    /// <summary>All alternative snapshots to restore the managed keyed state, in the order in which we should
    /// attempt to restore.</summary>
    public IReadOnlyList<StateObjectCollection<IKeyedStateHandle>> PrioritizedManagedKeyedState { get; }

    /// <summary>All alternative snapshots to restore the raw keyed state, in the order in which we should
    /// attempt to restore.</summary>
    public IReadOnlyList<StateObjectCollection<IKeyedStateHandle>> PrioritizedRawKeyedState { get; }

    /// <summary>The managed operator state from the job manager, which represents the ground truth about what
    /// this state should represent. This is the alternative with lowest priority.</summary>
    public StateObjectCollection<IOperatorStateHandle> JobManagerManagedOperatorState =>
        PrioritizedManagedOperatorState[^1];

    /// <summary>The raw operator state from the job manager, which represents the ground truth about what
    /// this state should represent. This is the alternative with lowest priority.</summary>
    public StateObjectCollection<IOperatorStateHandle> JobManagerRawOperatorState =>
        PrioritizedRawOperatorState[^1];

    /// <summary>The managed keyed state from the job manager, which represents the ground truth about what
    /// this state should represent. This is the alternative with lowest priority.</summary>
    public StateObjectCollection<IKeyedStateHandle> JobManagerManagedKeyedState =>
        PrioritizedManagedKeyedState[^1];

    /// <summary>The raw keyed state from the job manager, which represents the ground truth about what this
    /// state should represent. This is the alternative with lowest priority.</summary>
    public StateObjectCollection<IKeyedStateHandle> JobManagerRawKeyedState => PrioritizedRawKeyedState[^1];

    /// <summary>True if this was created for a restored operator, false otherwise. Restored operators are
    /// operators that participated in a previous checkpoint, even if they did not emit any state
    /// snapshots.</summary>
    public bool IsRestored => RestoredCheckpointId is not null;

    /// <summary>The checkpoint id if this was created for a restored operator, null otherwise. Restored
    /// operators are operators that participated in a previous checkpoint, even if they did not emit any
    /// state snapshots.</summary>
    public long? RestoredCheckpointId { get; }

    /// <summary>This method creates an alternative recovery option by replacing as much job manager state
    /// with higher prioritized (=local) alternatives as possible.</summary>
    /// <param name="jobManagerState">the state that the task got assigned from the job manager (this state
    /// lives in remote storage).</param>
    /// <param name="alternativesByPriority">local alternatives to the job manager state, ordered by
    /// priority.</param>
    /// <param name="extractIdentity">function to extract an identifier from a state object.</param>
    /// <returns>prioritized state alternatives.</returns>
    /// <typeparam name="TState">the type of the state objects we process.</typeparam>
    /// <typeparam name="TId">the type of object that represents the id the state object type.</typeparam>
    internal static IReadOnlyList<StateObjectCollection<TState>> ComputePrioritizedAlternatives<TState, TId>(
        StateObjectCollection<TState> jobManagerState,
        IEnumerable<StateObjectCollection<TState>> alternativesByPriority,
        Func<TState, TId> extractIdentity)
        where TState : class, IStateObject
        where TId : notnull =>
        TryComputeMixedLocalAndRemoteAlternative(
            jobManagerState, alternativesByPriority, extractIdentity, out var mergedAlternative)
            ? [mergedAlternative, jobManagerState]
            : [jobManagerState];

    /// <summary>This method creates an alternative recovery option by replacing as much job manager state
    /// with higher prioritized (=local) alternatives as possible.</summary>
    /// <param name="jobManagerState">the state that the task got assigned from the job manager (this state
    /// lives in remote storage).</param>
    /// <param name="alternativesByPriority">local alternatives to the job manager state, ordered by
    /// priority.</param>
    /// <param name="extractIdentity">function to extract an identifier from a state object.</param>
    /// <param name="mergedAlternative">A state collection where all JM state handles for which we could find
    /// local alternatives are replaced by the alternative with the highest priority.</param>
    /// <returns>false if the JM state is empty or nothing could be replaced.</returns>
    /// <typeparam name="TState">the type of the state objects we process.</typeparam>
    /// <typeparam name="TId">the type of object that represents the id the state object type.</typeparam>
    internal static bool TryComputeMixedLocalAndRemoteAlternative<TState, TId>(
        StateObjectCollection<TState> jobManagerState,
        IEnumerable<StateObjectCollection<TState>> alternativesByPriority,
        Func<TState, TId> extractIdentity,
        [NotNullWhen(true)] out StateObjectCollection<TState>? mergedAlternative)
        where TState : class, IStateObject
        where TId : notnull
    {
        // Build hash index over ids of the JM state
        Dictionary<TId, TState> indexById = jobManagerState.ToDictionary(extractIdentity);

        // Move through all alternative in order from high to low priority, and replace the JM state with the
        // same id
        var result = new List<TState>(jobManagerState.Count);
        foreach (TState stateHandle in alternativesByPriority.SelectMany(alternative => alternative))
        {
            if (indexById.Remove(extractIdentity(stateHandle)))
            {
                result.Add(stateHandle);
            }
        }

        // Nothing useful to return
        if (result.Count == 0)
        {
            mergedAlternative = null;
            return false;
        }

        // Add remaining JM state objects that we could not find in the alternatives to the result
        result.AddRange(indexById.Values);
        mergedAlternative = new StateObjectCollection<TState>(result);
        return true;
    }

    /// <summary>This helper method resolves the dependencies between the ground truth of the operator state
    /// obtained from the job manager and potential alternatives for recovery, e.g. from a task-local
    /// source.</summary>
    private static IReadOnlyList<StateObjectCollection<T>> ResolvePrioritizedAlternatives<T>(
        StateObjectCollection<T> jobManagerState,
        IEnumerable<StateObjectCollection<T>> alternativesByPriority,
        Func<T, T, bool> approve)
        where T : class, IStateObject
    {
        // Nothing to resolve if there are no alternatives, or the ground truth has already no state, or if we
        // can assume that a rescaling happened because we find more than one handle in the JM state (this is
        // more a sanity check).
        if (!jobManagerState.HasState || jobManagerState.Count != 1)
        {
            return [jobManagerState];
        }

        // As we know size is == 1
        T reference = jobManagerState.First();

        // This will contain the end result, we initialize it with the potential max. size.
        var approved = new List<StateObjectCollection<T>>();
        foreach (StateObjectCollection<T> alternative in alternativesByPriority)
        {
            // We found an alternative to the JM state if it has state, we have a 1:1 relationship, and the
            // approve-function signaled true.
            if (alternative.HasState
                && alternative.Count == 1
                && approve(reference, alternative.First()))
            {
                approved.Add(alternative);
            }
        }

        // Of course we include the ground truth as last alternative.
        approved.Add(jobManagerState);
        return approved;
    }

    private static bool HaveSamePartitions(IOperatorStateHandle reference, IOperatorStateHandle alternative)
    {
        IReadOnlyDictionary<string, OperatorStateMetaInfo> partitions = reference.StateNameToPartitionOffsets;
        IReadOnlyDictionary<string, OperatorStateMetaInfo> others = alternative.StateNameToPartitionOffsets;
        return partitions.Count == others.Count
            && partitions.All(entry => entry.Value.Equals(others.GetValueOrDefault(entry.Key)));
    }
}
