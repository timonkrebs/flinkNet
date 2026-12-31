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

using FlinkNet.Api.Common.Functions;
using FlinkNet.Runtime.State.Internal;

namespace FlinkNet.Runtime.State.Heap;

/// <summary>Heap-backed partitioned <see cref="Api.Common.State.IReducingState{T}"/> that is snapshotted into
/// files.</summary>
/// <param name="stateTable">The state table for which this state is associated to.</param>
/// <param name="reduceFunction">The reduce function used for reducing state.</param>
/// <typeparam name="TKey">The type of the key.</typeparam>
/// <typeparam name="TNamespace">The type of the namespace.</typeparam>
/// <typeparam name="T">The type of the value.</typeparam>
internal sealed class HeapReducingState<TKey, TNamespace, T>(
    StateTable<TKey, TNamespace, T> stateTable, IReduceFunction<T> reduceFunction)
    : AbstractHeapMergingState<TKey, TNamespace, T, T, T>(stateTable),
        IInternalReducingState<TKey, TNamespace, T>
{
    private readonly ReduceTransformation _reduceTransformation = new(reduceFunction);

    public override T? Get() => TryGetInternal(out T? value) ? value : default;

    public override void Add(T value)
    {
        if (value is null)
        {
            Clear();
            return;
        }

        StateTable.Transform(CurrentNamespace, value, _reduceTransformation);
    }

    protected override T MergeState(T a, T b) => reduceFunction.Reduce(a, b);

    private sealed class ReduceTransformation(IReduceFunction<T> reduceFunction)
        : IStateTransformationFunction<T, T>
    {
        public T Apply(bool hasPreviousState, T? previousState, T value) =>
            hasPreviousState ? reduceFunction.Reduce(previousState!, value) : value;
    }
}
