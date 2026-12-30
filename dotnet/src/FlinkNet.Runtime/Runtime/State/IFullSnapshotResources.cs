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
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Runtime.State.Metainfo;

namespace FlinkNet.Runtime.State;

/// <summary>
/// A <see cref="ISnapshotResources"/> to be used with <see cref="FullSnapshotAsyncWriter{TKey}"/> for writing
/// out a full snapshot or savepoint.
///
/// <para>PORT NOTE: Java also returns the decorator that compresses the data here. See
/// <see cref="AbstractStateBackend"/>.</para>
/// </summary>
/// <typeparam name="TKey">type of the backend keys.</typeparam>
[Internal]
public interface IFullSnapshotResources<TKey> : ISnapshotResources
{
    /// <summary>The list of meta info snapshots of the states.</summary>
    IReadOnlyList<StateMetaInfoSnapshot> MetaInfoSnapshots { get; }

    /// <summary>Returns a <see cref="IKeyValueStateIterator"/> for iterating over all key-value states for
    /// this snapshot resources.</summary>
    IKeyValueStateIterator CreateKVStateIterator();

    /// <summary>The <see cref="KeyGroupRange"/> of this snapshot.</summary>
    KeyGroupRange KeyGroupRange { get; }

    /// <summary>The serializer of the key.</summary>
    TypeSerializer<TKey> KeySerializer { get; }
}
