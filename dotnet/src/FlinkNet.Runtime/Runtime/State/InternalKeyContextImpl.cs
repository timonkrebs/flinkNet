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

using FlinkNet.Util;

namespace FlinkNet.Runtime.State;

/// <summary>The default <see cref="IInternalKeyContext{TKey}"/> implementation.</summary>
/// <param name="keyGroupRange">Range of key-groups for which this backend is responsible.</param>
/// <param name="numberOfKeyGroups">The number of key-groups aka max parallelism.</param>
/// <typeparam name="TKey">Type of the key.</typeparam>
/// <exception cref="Api.Common.Functions.InvalidTypesException">If the type cannot be used as a key, since it
/// has private fields.</exception>
public sealed class InternalKeyContextImpl<TKey>(KeyGroupRange keyGroupRange, int numberOfKeyGroups)
    : IInternalKeyContext<TKey>
{
    private readonly ContentEqualityComparer<TKey> _keyComparer = ContentEqualityComparer<TKey>.Default;

    /// <inheritdoc/>
    public TKey? CurrentKey { get; private set; }

    /// <inheritdoc/>
    public int CurrentKeyHashCode { get; private set; }

    /// <inheritdoc/>
    public int CurrentKeyGroupIndex { get; private set; } = -1;

    /// <inheritdoc/>
    public int NumberOfKeyGroups { get; } = numberOfKeyGroups;

    /// <inheritdoc/>
    public KeyGroupRange KeyGroupRange { get; } = keyGroupRange;

    /// <inheritdoc/>
    public void SetCurrentKey(TKey currentKey)
    {
        ArgumentNullException.ThrowIfNull(currentKey);
        CurrentKeyHashCode = _keyComparer.GetHashCode(currentKey);
        CurrentKey = currentKey;
    }

    /// <inheritdoc/>
    public void SetCurrentKeyGroupIndex(int currentKeyGroupIndex)
    {
        if (!KeyGroupRange.Contains(currentKeyGroupIndex))
        {
            throw KeyGroupRangeOffsets.NewIllegalKeyGroupException(currentKeyGroupIndex, KeyGroupRange);
        }
        CurrentKeyGroupIndex = currentKeyGroupIndex;
    }
}
