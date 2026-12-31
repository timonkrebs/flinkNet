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

using FlinkNet.Annotations;

namespace FlinkNet.Runtime.State;

/// <summary>
/// This interface is the current context of a keyed state. It provides information about the currently
/// selected key in the context, the corresponding key-group, and other key and key-grouping related
/// information.
///
/// <para>The typical use case for this interface is providing a view on the current-key selection aspects of
/// <see cref="IKeyedStateBackend{TKey}"/>.</para>
/// </summary>
/// <typeparam name="TKey">Type of the key.</typeparam>
[Internal]
public interface IInternalKeyContext<TKey>
{
    /// <summary>Used by states to access the current key. It is the default value if there is none.</summary>
    TKey? CurrentKey { get; }

    /// <summary>
    /// The hash code of the current key.
    ///
    /// <para>PORT NOTE: Java computes it for each access to the state, which is cheap for a string, since it
    /// remembers its hash code.</para>
    /// </summary>
    int CurrentKeyHashCode { get; }

    /// <summary>
    /// The key-group to which the current key belongs.
    ///
    /// <para>PORT NOTE: -1 as long as there is no current key. In Java, the current key is null then, but it
    /// can be an <c>int</c> here.</para>
    /// </summary>
    int CurrentKeyGroupIndex { get; }

    /// <summary>The number of key-groups aka max parallelism.</summary>
    int NumberOfKeyGroups { get; }

    /// <summary>The key groups for this backend.</summary>
    KeyGroupRange KeyGroupRange { get; }

    /// <summary>Set current key of the context.</summary>
    /// <param name="currentKey">the current key to set to.</param>
    void SetCurrentKey(TKey currentKey);

    /// <summary>Set current key group index of the context.</summary>
    /// <param name="currentKeyGroupIndex">the current key group index to set to.</param>
    /// <exception cref="ArgumentException">If this backend does not have the key group.</exception>
    void SetCurrentKeyGroupIndex(int currentKeyGroupIndex);
}
