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

namespace FlinkNet.Runtime.State;

/// <summary>
/// Base of all snapshots that are taken by the state backends and some other components in tasks.
///
/// <para>Each snapshot is composed of a collection of <see cref="IStateObject"/>s some of which may be
/// referenced by other checkpoints. The shared states will be registered at the shared state registry when
/// the handle is received by the checkpoint coordinator and will be discarded when the checkpoint is
/// discarded.</para>
///
/// <para>PORT NOTE: Java's <c>registerSharedStates</c> comes with incremental checkpoints. All other
/// checkpoints do not share state.</para>
/// </summary>
public interface ICompositeStateHandle : IStateObject
{
    /// <summary>
    /// The persisted data size during checkpoint execution in bytes. If incremental checkpoint is enabled,
    /// this value represents the incremental persisted data size, and usually smaller than
    /// <see cref="IStateObject.StateSize"/>. If the size is unknown, this property would return same result
    /// as <see cref="IStateObject.StateSize"/>.
    /// </summary>
    long CheckpointedSize { get; }
}
