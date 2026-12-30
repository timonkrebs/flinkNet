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

using System.Collections;
using System.Diagnostics.CodeAnalysis;
using FlinkNet.Runtime.State.Internal;

namespace FlinkNet.Runtime.State.Heap;

/// <summary>
/// Base class for state maps.
///
/// <para>PORT NOTE: all methods take the hash code of the key as well, see
/// <see cref="IInternalKeyContext{TKey}.CurrentKeyHashCode"/>. Java calls <c>hashCode</c> each time, but its
/// strings remember their hash code. A map never contains null, so that this and no state at all are the
/// same.</para>
/// </summary>
/// <typeparam name="TKey">type of key</typeparam>
/// <typeparam name="TNamespace">type of namespace</typeparam>
/// <typeparam name="TState">type of state</typeparam>
public abstract class StateMap<TKey, TNamespace, TState> : IEnumerable<IStateEntry<TKey, TNamespace, TState>>
{
    // Main interface methods of StateMap -------------------------------------------------------

    /// <summary>Whether this <see cref="StateMap{TKey, TNamespace, TState}"/> has no elements.</summary>
    public bool IsEmpty => Count == 0;

    /// <summary>The total number of entries in this
    /// <see cref="StateMap{TKey, TNamespace, TState}"/>.</summary>
    public abstract int Count { get; }

    /// <summary>Gets the state for the composite of active key and given namespace. The caller can modify the
    /// state object.</summary>
    /// <param name="key">the key. Not null.</param>
    /// <param name="keyHashCode">the hash code of the key.</param>
    /// <param name="ns">the namespace. Not null.</param>
    /// <param name="state">the state of the mapping with the specified key/namespace composite key.</param>
    /// <returns>whether a mapping for the specified key is found.</returns>
    public abstract bool TryGetValue(
        TKey key, int keyHashCode, TNamespace ns, [MaybeNullWhen(false)] out TState state);

    /// <summary>Returns whether this map contains the specified key/namespace composite key.</summary>
    /// <param name="key">the key in the composite key to search for. Not null.</param>
    /// <param name="keyHashCode">the hash code of the key.</param>
    /// <param name="ns">the namespace in the composite key to search for. Not null.</param>
    /// <returns>true if this map contains the specified key/namespace composite key, false
    /// otherwise.</returns>
    public abstract bool ContainsKey(TKey key, int keyHashCode, TNamespace ns);

    /// <summary>Maps the specified key/namespace composite key to the specified value.</summary>
    /// <param name="key">the key. Not null.</param>
    /// <param name="keyHashCode">the hash code of the key.</param>
    /// <param name="ns">the namespace. Not null.</param>
    /// <param name="state">the state. Not null.</param>
    public abstract void Put(TKey key, int keyHashCode, TNamespace ns, TState state);

    /// <summary>
    /// Removes the mapping for the composite of active key and given namespace. This method should be
    /// preferred over <see cref="TryRemove"/> when the caller is not interested in the old state.
    /// </summary>
    /// <param name="key">the key of the mapping to remove. Not null.</param>
    /// <param name="keyHashCode">the hash code of the key.</param>
    /// <param name="ns">the namespace of the mapping to remove. Not null.</param>
    public abstract void Remove(TKey key, int keyHashCode, TNamespace ns);

    /// <summary>Removes the mapping for the composite of active key and given namespace, returning the state
    /// that was found under the entry.</summary>
    /// <param name="key">the key of the mapping to remove. Not null.</param>
    /// <param name="keyHashCode">the hash code of the key.</param>
    /// <param name="ns">the namespace of the mapping to remove. Not null.</param>
    /// <param name="state">the state of the removed mapping.</param>
    /// <returns>whether a mapping for the specified key was found.</returns>
    public abstract bool TryRemove(
        TKey key, int keyHashCode, TNamespace ns, [MaybeNullWhen(false)] out TState state);

    /// <summary>
    /// Applies the given <see cref="IStateTransformationFunction{TState, T}"/> to the state, using the given
    /// value as second input argument. The result is then stored as the new state. This function is basically
    /// an optimization for get-update-put pattern.
    /// </summary>
    /// <param name="key">the key. Not null.</param>
    /// <param name="keyHashCode">the hash code of the key.</param>
    /// <param name="ns">the namespace. Not null.</param>
    /// <param name="value">the value to use in transforming the state. Can be null.</param>
    /// <param name="transformation">the transformation function.</param>
    /// <typeparam name="T">the type of the value.</typeparam>
    public abstract void Transform<T>(
        TKey key,
        int keyHashCode,
        TNamespace ns,
        T value,
        IStateTransformationFunction<TState, T> transformation);

    public abstract IStateIncrementalVisitor<TKey, TNamespace, TState> GetStateIncrementalVisitor(
        int recommendedMaxNumberOfReturnedRecords);

    /// <summary>Returns the entries, which the caller can only read. It can read other state meanwhile, but
    /// not add or remove any.</summary>
    public abstract IEnumerator<IStateEntry<TKey, TNamespace, TState>> GetEnumerator();

    IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();

    /// <summary>
    /// Creates a snapshot of this <see cref="StateMap{TKey, TNamespace, TState}"/>, to be written in
    /// checkpointing. Users should call <see cref="ReleaseSnapshot"/> after using the returned object.
    /// </summary>
    /// <returns>a snapshot from this <see cref="StateMap{TKey, TNamespace, TState}"/>, for
    /// checkpointing.</returns>
    public abstract StateMapSnapshot<TKey, TNamespace, TState> StateSnapshot();

    /// <summary>Releases a snapshot for this <see cref="StateMap{TKey, TNamespace, TState}"/>. This method
    /// should be called once a snapshot is no more needed.</summary>
    /// <param name="snapshotToRelease">the snapshot to release, which was previously created by this state
    /// map.</param>
    public virtual void ReleaseSnapshot(StateMapSnapshot<TKey, TNamespace, TState> snapshotToRelease)
    {
    }
}
