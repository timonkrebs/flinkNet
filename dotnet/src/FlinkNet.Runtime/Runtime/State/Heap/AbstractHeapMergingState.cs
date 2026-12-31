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
using FlinkNet.Runtime.State.Internal;

namespace FlinkNet.Runtime.State.Heap;

/// <summary>
/// Base class for <see cref="Api.Common.State.IMergingState{TIn, TOut}"/>
/// (<see cref="IInternalMergingState{TKey, TNamespace, TIn, TValue, TOut}"/>) that is stored on the heap.
///
/// <para>Contains Java's <c>AbstractHeapAppendingState</c>.</para>
/// </summary>
/// <typeparam name="TKey">The type of the key.</typeparam>
/// <typeparam name="TNamespace">The type of the namespace.</typeparam>
/// <typeparam name="TIn">The type of the input elements.</typeparam>
/// <typeparam name="TValue">The type of the values in the state.</typeparam>
/// <typeparam name="TOut">The type of the output elements.</typeparam>
internal abstract class AbstractHeapMergingState<TKey, TNamespace, TIn, TValue, TOut>
    : AbstractHeapState<TKey, TNamespace, TValue>, IInternalMergingState<TKey, TNamespace, TIn, TValue, TOut>
{
    /// <summary>The merge transformation function that implements the merge logic.</summary>
    private readonly MergeTransformation _mergeTransformation;

    /// <summary>Creates a new key/value state for the given hash map of key/value pairs.</summary>
    /// <param name="stateTable">The state table for which this state is associated to.</param>
    protected AbstractHeapMergingState(StateTable<TKey, TNamespace, TValue> stateTable)
        : base(stateTable) => _mergeTransformation = new MergeTransformation(this);

    public abstract TOut? Get();

    public abstract void Add(TIn value);

    public bool TryGetInternal([MaybeNullWhen(false)] out TValue value) =>
        StateTable.TryGetValue(CurrentNamespace, out value);

    public void UpdateInternal(TValue valueToStore) => StateTable.Put(CurrentNamespace, valueToStore);

    public void MergeNamespaces(TNamespace target, IReadOnlyCollection<TNamespace>? sources)
    {
        if (sources is null)
        {
            return; // nothing to do
        }

        TValue? merged = default;
        bool hasMerged = false;

        // merge the sources
        foreach (TNamespace source in sources)
        {
            // get and remove the next source per namespace/key
            if (StateTable.TryRemove(source, out TValue? sourceState))
            {
                merged = hasMerged ? MergeState(merged!, sourceState) : sourceState;
                hasMerged = merged is not null;
            }
        }

        // merge into the target, if needed
        if (hasMerged)
        {
            StateTable.Transform(target, merged!, _mergeTransformation);
        }
    }

    protected abstract TValue? MergeState(TValue a, TValue b);

    private sealed class MergeTransformation(
        AbstractHeapMergingState<TKey, TNamespace, TIn, TValue, TOut> state)
        : IStateTransformationFunction<TValue, TValue>
    {
        public TValue? Apply(bool hasPreviousState, TValue? targetState, TValue merged) =>
            hasPreviousState ? state.MergeState(targetState!, merged) : merged;
    }
}
