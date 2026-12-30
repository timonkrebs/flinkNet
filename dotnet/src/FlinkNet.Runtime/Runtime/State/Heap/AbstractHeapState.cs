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
using FlinkNet.Api.Common.State;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Runtime.State.Internal;

namespace FlinkNet.Runtime.State.Heap;

/// <summary>Base class for partitioned <see cref="IState"/> implementations that are backed by a regular heap
/// hash map. The concrete implementations define how the state is checkpointed.</summary>
/// <param name="stateTable">Map containing the actual key/value pairs.</param>
/// <typeparam name="TKey">The type of the key.</typeparam>
/// <typeparam name="TNamespace">The type of the namespace.</typeparam>
/// <typeparam name="TValue">The type of the values in the state.</typeparam>
internal abstract class AbstractHeapState<TKey, TNamespace, TValue>(
    StateTable<TKey, TNamespace, TValue> stateTable)
    : IInternalKvState<TKey, TNamespace, TValue>
{
    /// <summary>Map containing the actual key/value pairs.</summary>
    protected StateTable<TKey, TNamespace, TValue> StateTable { get; } = stateTable;

    /// <summary>The current namespace, which the access methods will refer to.</summary>
    [AllowNull]
    protected TNamespace CurrentNamespace { get; private set; }

    public TypeSerializer<TKey> KeySerializer => StateTable.KeySerializer;

    public TypeSerializer<TNamespace> NamespaceSerializer => StateTable.NamespaceSerializer;

    public TypeSerializer<TValue> ValueSerializer => StateTable.StateSerializer;

    public void Clear() => StateTable.Remove(CurrentNamespace);

    public void SetCurrentNamespace(TNamespace ns)
    {
        if (ns is null)
        {
            throw new ArgumentNullException(nameof(ns), "Namespace must not be null.");
        }
        CurrentNamespace = ns;
    }

    public IStateIncrementalVisitor<TKey, TNamespace, TValue> GetStateIncrementalVisitor(
        int recommendedMaxNumberOfReturnedRecords) =>
        StateTable.GetStateIncrementalVisitor(recommendedMaxNumberOfReturnedRecords);
}
