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
using FlinkNet.Runtime.State;

namespace FlinkNet.Runtime.Checkpoint;

/// <summary>Creates <see cref="StateObjectCollection{T}"/>s.</summary>
public static class StateObjectCollection
{
    /// <summary>Returns the empty collection. It cannot be changed.</summary>
    public static StateObjectCollection<T> Empty<T>()
        where T : class?, IStateObject? => StateObjectCollection<T>.EmptyCollection;

    public static StateObjectCollection<T> EmptyIfNull<T>(StateObjectCollection<T>? collection)
        where T : class?, IStateObject? => collection ?? Empty<T>();

    /// <summary>Returns a collection with one state object. It cannot be changed.</summary>
    public static StateObjectCollection<T> Singleton<T>(T stateObject)
        where T : class?, IStateObject? => new(new[] { stateObject });

    public static StateObjectCollection<T> SingletonOrEmpty<T>(T? stateObject)
        where T : class, IStateObject => stateObject is null ? Empty<T>() : Singleton(stateObject);
}

/// <summary>This class represents a generic collection for <see cref="IStateObject"/>s. Being a state object
/// itself, it delegates <see cref="DiscardState"/> to all contained state objects and computes
/// <see cref="StateSize"/> as sum of the state sizes of all contained objects.</summary>
/// <typeparam name="T">type of the contained state objects.</typeparam>
public class StateObjectCollection<T> : ICollection<T>, IReadOnlyCollection<T>, IStateObject
    where T : class?, IStateObject?
{
    /// <summary>The empty StateObjectCollection.</summary>
    internal static readonly StateObjectCollection<T> EmptyCollection = new(Array.Empty<T>());

    /// <summary>Wrapped collection that contains the state objects.</summary>
    private readonly ICollection<T> _stateObjects;

    /// <summary>Creates a new StateObjectCollection that is backed by a <see cref="List{T}"/>.</summary>
    public StateObjectCollection()
        : this(new List<T>())
    {
    }

    /// <summary>Creates a new StateObjectCollection wraps the given collection and delegates to it.</summary>
    /// <param name="stateObjects">collection of state objects to wrap.</param>
    public StateObjectCollection(ICollection<T>? stateObjects) => _stateObjects = stateObjects ?? [];

    /// <inheritdoc cref="ICollection{T}.Count"/>
    public int Count => _stateObjects.Count;

    /// <inheritdoc/>
    public bool IsReadOnly => _stateObjects.IsReadOnly;

    /// <inheritdoc/>
    public bool Contains(T item) => _stateObjects.Contains(item);

    /// <inheritdoc/>
    public void CopyTo(T[] array, int arrayIndex) => _stateObjects.CopyTo(array, arrayIndex);

    /// <inheritdoc/>
    public IEnumerator<T> GetEnumerator() => _stateObjects.GetEnumerator();

    IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();

    /// <inheritdoc/>
    public void Add(T item) => _stateObjects.Add(item);

    /// <inheritdoc/>
    public bool Remove(T item) => _stateObjects.Remove(item);

    /// <inheritdoc/>
    public void Clear() => _stateObjects.Clear();

    /// <inheritdoc/>
    public void DiscardState() => StateUtil.BestEffortDiscardAllStateObjects(_stateObjects);

    /// <inheritdoc/>
    public long StateSize => _stateObjects.Sum(StateUtil.GetStateSize);

    /// <inheritdoc/>
    public void CollectSizeStats(StateObjectSizeStatsCollector collector)
    {
        foreach (T stateObject in _stateObjects)
        {
            stateObject?.CollectSizeStats(collector);
        }
    }

    /// <summary>The size of what was written for this checkpoint, see
    /// <see cref="ICompositeStateHandle.CheckpointedSize"/>.</summary>
    public long CheckpointedSize => _stateObjects.Sum(stateObject =>
        (stateObject as ICompositeStateHandle)?.CheckpointedSize ?? StateUtil.GetStateSize(stateObject));

    /// <summary>True if this contains at least one <see cref="IStateObject"/>.</summary>
    public bool HasState => _stateObjects.Any(stateObject => stateObject is not null);

    /// <summary>Whether the other collection contains the same state objects, in any order.</summary>
    public override bool Equals(object? obj)
    {
        if (ReferenceEquals(this, obj))
        {
            return true;
        }
        if (obj is not StateObjectCollection<T> that || Count != that.Count)
        {
            return false;
        }

        ILookup<T, T> others = that.ToLookup(stateObject => stateObject);
        return this.ToLookup(stateObject => stateObject)
            .All(equalObjects => equalObjects.Count() == others[equalObjects.Key].Count());
    }

    /// <summary>
    /// Returns the hash code.
    ///
    /// <para>PORT NOTE: in Java, the hash code depends on the order of the state objects, although it does
    /// not matter for <see cref="Equals"/>.</para>
    /// </summary>
    public override int GetHashCode()
    {
        int hashCode = Count;
        foreach (T stateObject in _stateObjects)
        {
            hashCode = unchecked(hashCode + (stateObject?.GetHashCode() ?? 0));
        }
        return hashCode;
    }

    public override string ToString() => $"StateObjectCollection{{[{string.Join(", ", _stateObjects)}]}}";
}
