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

/// <summary>Heap-backed partitioned <see cref="Api.Common.State.IAggregatingState{TIn, TOut}"/> that is
/// snapshotted into files.</summary>
/// <param name="stateTable">The state table for which this state is associated to.</param>
/// <param name="aggregateFunction">The aggregating function used for aggregating state.</param>
/// <typeparam name="TKey">The type of the key.</typeparam>
/// <typeparam name="TNamespace">The type of the namespace.</typeparam>
/// <typeparam name="TIn">The type of the value added to the state.</typeparam>
/// <typeparam name="TAcc">The type of the value stored in the state (the accumulator type).</typeparam>
/// <typeparam name="TOut">The type of the value returned from the state.</typeparam>
internal sealed class HeapAggregatingState<TKey, TNamespace, TIn, TAcc, TOut>(
    StateTable<TKey, TNamespace, TAcc> stateTable, IAggregateFunction<TIn, TAcc, TOut> aggregateFunction)
    : AbstractHeapMergingState<TKey, TNamespace, TIn, TAcc, TOut>(stateTable),
        IInternalAggregatingState<TKey, TNamespace, TIn, TAcc, TOut>
{
    private readonly AggregateTransformation _aggregateTransformation = new(aggregateFunction);

    public override TOut? Get() =>
        TryGetInternal(out TAcc? accumulator) ? aggregateFunction.GetResult(accumulator) : default;

    public override void Add(TIn value)
    {
        if (value is null)
        {
            Clear();
            return;
        }

        StateTable.Transform(CurrentNamespace, value, _aggregateTransformation);
    }

    protected override TAcc MergeState(TAcc a, TAcc b) => aggregateFunction.Merge(a, b);

    private sealed class AggregateTransformation(IAggregateFunction<TIn, TAcc, TOut> aggregateFunction)
        : IStateTransformationFunction<TAcc, TIn>
    {
        public TAcc Apply(bool hasPreviousState, TAcc? accumulator, TIn value) =>
            aggregateFunction.Add(
                value, hasPreviousState ? accumulator! : aggregateFunction.CreateAccumulator());
    }
}
