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

using FlinkNet.Runtime.State.Internal;
using FlinkNet.Util;

namespace FlinkNet.Runtime.State.Ttl;

/// <summary>Incremental cleanup of state with TTL.</summary>
/// <param name="cleanupSize">max number of queued keys to incrementally cleanup upon state access</param>
/// <param name="originalState">the state, whose values have a timestamp</param>
/// <param name="filterUnexpired">removes the expired parts of a value, and returns false if nothing is
/// left</param>
/// <typeparam name="TKey">type of state key</typeparam>
/// <typeparam name="TNamespace">type of state namespace</typeparam>
/// <typeparam name="TTtlValue">type of state value with a timestamp</typeparam>
internal sealed class TtlIncrementalCleanup<TKey, TNamespace, TTtlValue>(
    int cleanupSize,
    IInternalKvState<TKey, TNamespace, TTtlValue> originalState,
    TtlIncrementalCleanup<TKey, TNamespace, TTtlValue>.UnexpiredFilter filterUnexpired)
    : IKeySelectionListener<TKey>
{
    /// <summary>Global state entry iterator is advanced for <c>cleanupSize</c> entries every state and/or
    /// record processing.</summary>
    private IStateIncrementalVisitor<TKey, TNamespace, TTtlValue>? _stateIterator;

    /// <summary>Removes the expired parts of a value, and returns false if nothing is left.</summary>
    public delegate bool UnexpiredFilter(ref TTtlValue value);

    /// <summary>Cleans up for every record.</summary>
    void IKeySelectionListener<TKey>.KeySelected(TKey newKey) => StateAccessed();

    public void StateAccessed()
    {
        try
        {
            if (_stateIterator is null || !_stateIterator.HasNext())
            {
                _stateIterator = originalState.GetStateIncrementalVisitor(cleanupSize);
            }
            RunCleanup(_stateIterator);
        }
        catch (Exception e)
        {
            throw new FlinkRuntimeException("Failed to incrementally clean up state with TTL", e);
        }
    }

    private void RunCleanup(IStateIncrementalVisitor<TKey, TNamespace, TTtlValue> stateIterator)
    {
        int entryNum = 0;
        while (entryNum < cleanupSize && stateIterator.HasNext())
        {
            IReadOnlyList<IStateEntry<TKey, TNamespace, TTtlValue>> nextEntries = stateIterator.NextEntries();
            if (nextEntries.Count == 0)
            {
                return;
            }

            foreach (IStateEntry<TKey, TNamespace, TTtlValue> state in nextEntries)
            {
                TTtlValue originalValue = state.State;
                TTtlValue cleanState = originalValue;
                if (!filterUnexpired(ref cleanState))
                {
                    stateIterator.Remove(state);
                }
                else if (!typeof(TTtlValue).IsValueType && !ReferenceEquals(cleanState, originalValue))
                {
                    stateIterator.Update(state, cleanState);
                }
            }

            entryNum += nextEntries.Count;
        }
    }
}
