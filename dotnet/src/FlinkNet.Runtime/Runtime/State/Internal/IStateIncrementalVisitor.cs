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

namespace FlinkNet.Runtime.State.Internal;

/// <summary>
/// The state entry visitor which supports remove and update of the last returned entries. Unlike an
/// enumerator, it tolerates changes to the state between two calls. It then may miss entries, or return them
/// twice.
/// </summary>
/// <typeparam name="TKey">type of key.</typeparam>
/// <typeparam name="TNamespace">type of namespace.</typeparam>
/// <typeparam name="TState">type of state.</typeparam>
public interface IStateIncrementalVisitor<TKey, TNamespace, TState>
{
    /// <summary>Whether the visitor potentially has some next entries to return.</summary>
    bool HasNext();

    /// <summary>
    /// Return some next entries which are available at the moment.
    ///
    /// <para>If empty collection is returned, it does not mean yet that no more entries can be returned next
    /// time. <see cref="HasNext"/> should be checked for this purpose.</para>
    /// </summary>
    IReadOnlyList<IStateEntry<TKey, TNamespace, TState>> NextEntries();

    /// <summary>Removes one of the last returned entries.</summary>
    void Remove(IStateEntry<TKey, TNamespace, TState> stateEntry);

    /// <summary>Changes the state of one of the last returned entries.</summary>
    void Update(IStateEntry<TKey, TNamespace, TState> stateEntry, TState newValue);
}
