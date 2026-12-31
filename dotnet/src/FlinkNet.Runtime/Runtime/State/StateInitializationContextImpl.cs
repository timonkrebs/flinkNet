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

using FlinkNet.Api.Common.State;

namespace FlinkNet.Runtime.State;

/// <summary>Default implementation of <see cref="IStateInitializationContext"/>.</summary>
/// <param name="restoredCheckpointId">The id of the restored checkpoint, or null.</param>
/// <param name="operatorStateStore">The operator state.</param>
/// <param name="keyedStateStore">The keyed state, or null if the operator is not keyed.</param>
/// <param name="rawKeyedStateInputs">The restored streams with keyed state.</param>
/// <param name="rawOperatorStateInputs">The restored streams with operator state.</param>
public class StateInitializationContextImpl(
    long? restoredCheckpointId,
    IOperatorStateStore operatorStateStore,
    IKeyedStateStore? keyedStateStore,
    IEnumerable<KeyGroupStatePartitionStreamProvider> rawKeyedStateInputs,
    IEnumerable<StatePartitionStreamProvider> rawOperatorStateInputs) : IStateInitializationContext
{
    /// <inheritdoc/>
    public long? RestoredCheckpointId => restoredCheckpointId;

    /// <inheritdoc/>
    public IOperatorStateStore OperatorStateStore => operatorStateStore;

    /// <inheritdoc/>
    public IKeyedStateStore KeyedStateStore => keyedStateStore ?? throw NewNotKeyedException();

    /// <inheritdoc/>
    public IEnumerable<StatePartitionStreamProvider> RawOperatorStateInputs => rawOperatorStateInputs;

    /// <inheritdoc/>
    public IEnumerable<KeyGroupStatePartitionStreamProvider> RawKeyedStateInputs =>
        keyedStateStore is not null ? rawKeyedStateInputs : throw NewNotKeyedException();

    private static InvalidOperationException NewNotKeyedException() =>
        new("Attempt to access keyed state from non-keyed operator.");
}
