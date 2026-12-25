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

/// <summary>An <see cref="ISinkWriter{TInput}"/> that performs the first part of a two-phase commit
/// protocol.</summary>
/// <typeparam name="TInput">The type of the sink writer's input.</typeparam>
/// <typeparam name="TCommittable">The type of the committables.</typeparam>
[Public]
public interface ICommittingSinkWriter<in TInput, TCommittable> : ISinkWriter<TInput>
{
    /// <summary>
    /// Prepares for a commit.
    ///
    /// <para>This method will be called after <see cref="ISinkWriter{TInput}.Flush"/> and before
    /// <see cref="IStatefulSinkWriter{TInput, TWriterState}.SnapshotState"/>.</para>
    /// </summary>
    /// <returns>The data to commit as the second step of the two-phase commit protocol.</returns>
    /// <exception cref="IOException">Thrown if fail to prepare for a commit.</exception>
    ICollection<TCommittable> PrepareCommit();
}
