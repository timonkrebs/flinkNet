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

/// <summary>Heap-backed partitioned <see cref="Api.Common.State.IValueState{T}"/> that is snapshotted into
/// files.</summary>
/// <param name="stateTable">The state table for which this state is associated to.</param>
/// <typeparam name="TKey">The type of the key.</typeparam>
/// <typeparam name="TNamespace">The type of the namespace.</typeparam>
/// <typeparam name="T">The type of the value.</typeparam>
internal sealed class HeapValueState<TKey, TNamespace, T>(StateTable<TKey, TNamespace, T> stateTable)
    : AbstractHeapState<TKey, TNamespace, T>(stateTable), IInternalValueState<TKey, TNamespace, T>
{
    public T? Value() => TryGetValue(out T? value) ? value : default;

    public bool TryGetValue([MaybeNullWhen(false)] out T value) =>
        StateTable.TryGetValue(CurrentNamespace, out value);

    public void Update(T? value)
    {
        if (value is null)
        {
            Clear();
        }
        else
        {
            StateTable.Put(CurrentNamespace, value);
        }
    }
}
