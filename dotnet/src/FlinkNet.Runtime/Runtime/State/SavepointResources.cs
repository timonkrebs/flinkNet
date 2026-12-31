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
using FlinkNet.Core.Fs;

namespace FlinkNet.Runtime.State;

/// <summary>
/// Any <see cref="SavepointResources{TKey}"/>.
///
/// <para>PORT NOTE: stands in for Java's <c>SavepointResources&lt;?&gt;</c>.</para>
/// </summary>
/// <param name="preferredSnapshotExecutionType">Whether the savepoint should be written right away.</param>
[Internal]
public abstract class SavepointResources(SnapshotExecutionType preferredSnapshotExecutionType)
{
    public SnapshotExecutionType PreferredSnapshotExecutionType { get; } = preferredSnapshotExecutionType;

    /// <summary>Creates a runner that writes the savepoint.</summary>
    /// <param name="description">Descriptive name that will appear in the log outputs.</param>
    /// <param name="cancelStreamRegistry">The savepoint is cancelled when it is closed.</param>
    internal abstract ISnapshotStrategyRunner<IKeyedStateHandle> CreateRunner(
        string description, CloseableRegistry cancelStreamRegistry);
}

/// <summary>Savepoint resources for a <see cref="IKeyedStateBackend{TKey}"/>. This is only a container for
/// the <see cref="IFullSnapshotResources{TKey}"/> that will be used by the
/// <see cref="SnapshotStrategyRunner{T, TResources}"/> and gives the preferred execution type of the
/// savepoint.</summary>
/// <typeparam name="TKey">The key by which state is keyed.</typeparam>
/// <param name="snapshotResources">The resources of the snapshot.</param>
/// <param name="preferredSnapshotExecutionType">Whether the savepoint should be written right away.</param>
[Internal]
public class SavepointResources<TKey>(
    IFullSnapshotResources<TKey> snapshotResources, SnapshotExecutionType preferredSnapshotExecutionType)
    : SavepointResources(preferredSnapshotExecutionType)
{
    public IFullSnapshotResources<TKey> SnapshotResources { get; } = snapshotResources;

    /// <inheritdoc/>
    internal override ISnapshotStrategyRunner<IKeyedStateHandle> CreateRunner(
        string description, CloseableRegistry cancelStreamRegistry) =>
        new SnapshotStrategyRunner<IKeyedStateHandle, IFullSnapshotResources<TKey>>(
            description,
            new SavepointSnapshotStrategy<TKey>(SnapshotResources),
            cancelStreamRegistry,
            PreferredSnapshotExecutionType);
}
