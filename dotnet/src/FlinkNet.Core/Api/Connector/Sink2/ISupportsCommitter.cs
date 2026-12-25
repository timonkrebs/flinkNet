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
/// A mixin interface for an <see cref="ISink{TInput}"/> which supports exactly-once semantics using a
/// two-phase commit protocol. The sink consists of an
/// <see cref="ICommittingSinkWriter{TInput, TCommittable}"/> that performs the precommits and an
/// <see cref="ICommitter{TCommittable}"/> that actually commits the data. To facilitate the separation, the
/// writer creates <i>committables</i> on checkpoint or end of input and sends them to the committer.
///
/// <para>All configuration should be validated eagerly. The respective sink writers and committers are
/// transient and will only be created in the subtasks on the taskmanagers.</para>
/// </summary>
/// <typeparam name="TCommittable">The type of the committables.</typeparam>
[Public]
public interface ISupportsCommitter<TCommittable>
{
    /// <summary>
    /// Creates a committer that permanently makes the previously written data visible through
    /// <see cref="ICommitter{TCommittable}.Commit"/>.
    /// </summary>
    /// <param name="context">The context information for the committer initialization.</param>
    /// <returns>A committer for the two-phase commit protocol.</returns>
    /// <exception cref="IOException">Thrown for any failure during creation.</exception>
    ICommitter<TCommittable> CreateCommitter(ICommitterInitContext context);

    /// <summary>Returns the serializer of the committable type.</summary>
    ISimpleVersionedSerializer<TCommittable> GetCommittableSerializer();
}
