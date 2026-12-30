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

namespace FlinkNet.Runtime.State.Heap;

/// <summary>Heap-backed partitioned <see cref="Api.Common.State.IListState{T}"/> that is snapshotted into
/// files.</summary>
/// <param name="stateTable">The state table for which this state is associated to.</param>
/// <typeparam name="TKey">The type of the key.</typeparam>
/// <typeparam name="TNamespace">The type of the namespace.</typeparam>
/// <typeparam name="T">The type of the elements.</typeparam>
internal sealed class HeapListState<TKey, TNamespace, T>(StateTable<TKey, TNamespace, IList<T>> stateTable)
    : AbstractHeapMergingState<TKey, TNamespace, T, IList<T>, IEnumerable<T>>(stateTable),
        IInternalListState<TKey, TNamespace, T>
{
    // --------------------------------------------------------------------------------------------
    //  state access
    // --------------------------------------------------------------------------------------------

    public override IEnumerable<T>? Get() => TryGetInternal(out IList<T>? list) ? list : null;

    public override void Add(T value)
    {
        CheckElement(value);
        if (!TryGetInternal(out IList<T>? list))
        {
            list = new List<T>();
            StateTable.Put(CurrentNamespace, list);
        }
        list.Add(value);
    }

    public void Update(IList<T> values)
    {
        CheckValues(values);
        if (values.Count == 0)
        {
            Clear();
            return;
        }

        var newStateList = new List<T>(values.Count);
        foreach (T value in values)
        {
            newStateList.Add(CheckElement(value));
        }
        StateTable.Put(CurrentNamespace, newStateList);
    }

    public void AddAll(IList<T> values)
    {
        CheckValues(values);
        if (values.Count > 0)
        {
            StateTable.Transform(CurrentNamespace, values, AddAllTransformation.Instance);
        }
    }

    // --------------------------------------------------------------------------------------------
    //  state merging
    // --------------------------------------------------------------------------------------------

    protected override IList<T> MergeState(IList<T> a, IList<T> b)
    {
        foreach (T element in b)
        {
            a.Add(element);
        }
        return a;
    }

    private static void CheckValues(IList<T> values)
    {
        if (values is null)
        {
            throw new ArgumentNullException(nameof(values), "List of values to add cannot be null.");
        }
    }

    private static T CheckElement(T value) =>
        value ?? throw new ArgumentNullException(nameof(value), "You cannot add null to a ListState.");

    private sealed class AddAllTransformation : IStateTransformationFunction<IList<T>, IList<T>>
    {
        public static readonly AddAllTransformation Instance = new();

        public IList<T> Apply(bool hasPreviousState, IList<T>? previousState, IList<T> values)
        {
            IList<T> newState = hasPreviousState ? previousState! : new List<T>(values.Count);
            foreach (T value in values)
            {
                newState.Add(CheckElement(value));
            }
            return newState;
        }
    }
}
