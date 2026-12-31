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
using FlinkNet.Runtime.State;

namespace FlinkNet.Runtime.Checkpoint;

/// <summary>
/// Current default implementation of <see cref="IOperatorStateRepartitioner{T}"/> that redistributes state in
/// round robin fashion.
///
/// <para>PORT NOTE: the elements of a list keep their order, and those of a union list have the same order in
/// all parallel instances. In Java, the order depends on the hashes of the files.</para>
/// </summary>
[Internal]
public sealed class RoundRobinOperatorStateRepartitioner : IOperatorStateRepartitioner<IOperatorStateHandle>
{
    public static readonly RoundRobinOperatorStateRepartitioner Instance = new();

    /// <inheritdoc/>
    public IReadOnlyList<IReadOnlyList<IOperatorStateHandle>> RepartitionState(
        IReadOnlyList<IReadOnlyList<IOperatorStateHandle>> previousParallelSubtaskStates,
        int oldParallelism,
        int newParallelism)
    {
        ArgumentNullException.ThrowIfNull(previousParallelSubtaskStates);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(newParallelism);
        if (previousParallelSubtaskStates.Count != oldParallelism)
        {
            throw new ArgumentException(
                "This method still depends on the order of the new and old operators",
                nameof(previousParallelSubtaskStates));
        }

        IEnumerable<NamedState> unionStates = CollectStates(
            previousParallelSubtaskStates, OperatorStateMode.Union);
        IEnumerable<NamedState> broadcastStates =
            CollectStates(previousParallelSubtaskStates, OperatorStateMode.Broadcast);

        var fileOrder = new Dictionary<IStreamStateHandle, int>();
        foreach (IOperatorStateHandle handle in previousParallelSubtaskStates.SelectMany(handles => handles))
        {
            fileOrder.TryAdd(handle.DelegateStateHandle, fileOrder.Count);
        }

        // We only round-robin repartition UNION state if new parallelism equals to the old one.
        if (newParallelism == oldParallelism)
        {
            unionStates = [.. unionStates];
            broadcastStates = [.. broadcastStates.Where(state => state.NumberOfSubtasks < oldParallelism)];
            if (!unionStates.Any() && !broadcastStates.Any())
            {
                return previousParallelSubtaskStates;
            }

            MergedHandles[] mergedHandles =
                [.. previousParallelSubtaskStates.Select(handles => new MergedHandles(handles))];
            RepartitionUnionState(unionStates, mergedHandles);

            // TODO: Currently if some tasks is finished, we would rescale the remaining state. A better
            // solution would be not touch the non-empty subtask state and only fix the empty ones.
            RepartitionBroadcastState(broadcastStates, mergedHandles);
            return ToHandles(mergedHandles, fileOrder);
        }

        // We will use this to merge w.r.t. the stream state handles for each parallel subtask inside the maps
        MergedHandles[] result = [.. Enumerable.Range(0, newParallelism).Select(_ => new MergedHandles([]))];

        // Start with the state handles we distribute round robin by splitting by offsets
        RepartitionSplitState(
            CollectStates(previousParallelSubtaskStates, OperatorStateMode.SplitDistribute), result);

        // Now we also add the state handles marked for union to all parallel instances
        RepartitionUnionState(unionStates, result);

        // Now we also add the state handles marked for uniform broadcast to all parallel instances
        RepartitionBroadcastState(broadcastStates, result);
        return ToHandles(result, fileOrder);
    }

    private static IReadOnlyList<IOperatorStateHandle>[] ToHandles(
        MergedHandles[] mergedHandles, Dictionary<IStreamStateHandle, int> fileOrder) =>
        Array.ConvertAll(mergedHandles, handles => handles.ToHandles(fileOrder));

    /// <summary>Collects the states with a mode, with all their locations.</summary>
    private static IEnumerable<NamedState> CollectStates(
        IReadOnlyList<IReadOnlyList<IOperatorStateHandle>> parallelSubtaskStates, OperatorStateMode mode) =>
        from subtaskIndex in Enumerable.Range(0, parallelSubtaskStates.Count)
        from handle in parallelSubtaskStates[subtaskIndex]
        from entry in handle.StateNameToPartitionOffsets
        where entry.Value.DistributionMode == mode
        group new StateLocation(subtaskIndex, handle.DelegateStateHandle, entry.Value) by entry.Key into state
        select new NamedState(state.Key, [.. state]);

    private static void RepartitionSplitState(IEnumerable<NamedState> states, MergedHandles[] mergedHandles)
    {
        int newParallelism = mergedHandles.Length;
        int startSubtask = 0;

        // Iterate all named states and repartition one named state at a time per iteration
        foreach (NamedState state in states)
        {
            // Determine actual number of partitions for this named state
            int totalPartitions = state.Locations.Sum(location => location.MetaInfo.Offsets.Length);
            (int baseFraction, int remainder) = Math.DivRem(totalPartitions, newParallelism);
            int locationIndex = 0;
            int offsetIndex = 0;
            for (int i = 0; i < newParallelism; ++i)
            {
                // Distribute odd partitions while we still have some, one at a time
                int partitionsToAssign = i < remainder ? baseFraction + 1 : baseFraction;
                while (partitionsToAssign > 0)
                {
                    StateLocation location = state.Locations[locationIndex];
                    long[] offsets = location.MetaInfo.Offsets;
                    int count = Math.Min(offsets.Length - offsetIndex, partitionsToAssign);
                    if (count > 0)
                    {
                        mergedHandles[(startSubtask + i) % newParallelism].Add(
                            state.Name,
                            location with
                            {
                                MetaInfo = new OperatorStateMetaInfo(
                                    offsets.AsSpan(offsetIndex, count).ToArray(),
                                    OperatorStateMode.SplitDistribute),
                            });
                    }

                    partitionsToAssign -= count;
                    offsetIndex += count;
                    if (offsetIndex == offsets.Length)
                    {
                        offsetIndex = 0;
                        ++locationIndex;
                    }
                }
            }

            // Begin our next redistribution round with the first parallel instance that did not get an odd
            // partition to ensure fair load balance
            startSubtask = (startSubtask + remainder) % newParallelism;
        }
    }

    private static void RepartitionUnionState(IEnumerable<NamedState> states, MergedHandles[] mergedHandles)
    {
        foreach (NamedState state in states)
        {
            foreach (MergedHandles handles in mergedHandles)
            {
                state.Locations.ForEach(location => handles.Add(state.Name, location));
            }
        }
    }

    private static void RepartitionBroadcastState(
        IEnumerable<NamedState> states, MergedHandles[] mergedHandles)
    {
        foreach (NamedState state in states)
        {
            // for each name, pick the i-th entry
            for (int i = 0; i < mergedHandles.Length; ++i)
            {
                mergedHandles[i].Add(state.Name, state.Locations[i % state.Locations.Count]);
            }
        }
    }

    /// <summary>Where a previous subtask has stored a state.</summary>
    private readonly record struct StateLocation(
        int SubtaskIndex, IStreamStateHandle Handle, OperatorStateMetaInfo MetaInfo);

    private sealed record NamedState(string Name, List<StateLocation> Locations)
    {
        /// <summary>How many of the previous subtasks have this state.</summary>
        internal int NumberOfSubtasks => Locations.DistinctBy(location => location.SubtaskIndex).Count();
    }

    /// <summary>The handles of a new subtask: one per file, for all states that it reads from it.</summary>
    private sealed class MergedHandles
    {
        private readonly Dictionary<IStreamStateHandle, Dictionary<string, OperatorStateMetaInfo>>
            _statesByFile = [];

        internal MergedHandles(IEnumerable<IOperatorStateHandle> handles)
        {
            foreach (IOperatorStateHandle handle in handles)
            {
                _statesByFile.Add(handle.DelegateStateHandle, new(handle.StateNameToPartitionOffsets));
            }
        }

        internal void Add(string stateName, StateLocation location)
        {
            if (!_statesByFile.TryGetValue(
                location.Handle, out Dictionary<string, OperatorStateMetaInfo>? states))
            {
                states = [];
                _statesByFile.Add(location.Handle, states);
            }

            states[stateName] = location.MetaInfo;
        }

        internal IReadOnlyList<IOperatorStateHandle> ToHandles(
            Dictionary<IStreamStateHandle, int> fileOrder) =>
            [..
                from entry in _statesByFile
                orderby fileOrder[entry.Key]
                select new OperatorStreamStateHandle(entry.Value, entry.Key)];
    }
}
