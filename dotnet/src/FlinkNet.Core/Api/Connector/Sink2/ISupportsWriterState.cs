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
using FlinkNet.Core.Io;

namespace FlinkNet.Api.Connector.Sink2;

/// <summary>
/// A mixin interface for an <see cref="ISink{TInput}"/> which supports an
/// <see cref="IStatefulSinkWriter{TInput, TWriterState}"/>.
///
/// <para>All configuration should be validated eagerly. The respective sink writers are transient and will
/// only be created in the subtasks on the taskmanagers.</para>
/// </summary>
/// <typeparam name="TInput">The type of the sink's input.</typeparam>
/// <typeparam name="TWriterState">The type of the sink writer's state.</typeparam>
[Public]
public interface ISupportsWriterState<in TInput, TWriterState>
{
    /// <summary>
    /// Create an <see cref="IStatefulSinkWriter{TInput, TWriterState}"/> from a recovered state.
    /// </summary>
    /// <param name="context">The runtime context.</param>
    /// <param name="recoveredState">The state to recover from.</param>
    /// <returns>A sink writer.</returns>
    /// <exception cref="IOException">Thrown for any failure during creation.</exception>
    IStatefulSinkWriter<TInput, TWriterState> RestoreWriter(
        IWriterInitContext context, ICollection<TWriterState> recoveredState);

    /// <summary>
    /// Any stateful sink needs to provide this state serializer and implement
    /// <see cref="IStatefulSinkWriter{TInput, TWriterState}.SnapshotState"/> properly. The respective state
    /// is used in <see cref="RestoreWriter"/> on recovery.
    /// </summary>
    /// <returns>The serializer of the writer's state type.</returns>
    ISimpleVersionedSerializer<TWriterState> GetWriterStateSerializer();
}
