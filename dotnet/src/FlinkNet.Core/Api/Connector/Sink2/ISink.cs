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

namespace FlinkNet.Api.Connector.Sink2;

/// <summary>
/// Base interface for developing a sink. A basic <see cref="ISink{TInput}"/> is a stateless sink that can
/// flush data on checkpoint to achieve at-least-once consistency. Sinks with additional requirements should
/// implement <see cref="ISupportsWriterState{TInput, TWriterState}"/> or
/// <see cref="ISupportsCommitter{TCommittable}"/>.
///
/// <para>All configuration should be validated eagerly. The respective sink writers are transient and will
/// only be created in the subtasks on the taskmanagers.</para>
/// </summary>
/// <typeparam name="TInput">The type of the sink's input.</typeparam>
[Public]
public interface ISink<in TInput>
{
    /// <summary>
    /// Creates an <see cref="ISinkWriter{TInput}"/>.
    /// </summary>
    /// <param name="context">The runtime context.</param>
    /// <returns>A sink writer.</returns>
    /// <exception cref="IOException">Thrown for any failure during creation.</exception>
    ISinkWriter<TInput> CreateWriter(IWriterInitContext context);
}
