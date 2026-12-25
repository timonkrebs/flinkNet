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
/// The <see cref="ICommitter{TCommittable}"/> is responsible for committing the data staged by the
/// <see cref="ICommittingSinkWriter{TInput, TCommittable}"/> in the second step of a two-phase commit
/// protocol.
///
/// <para>A commit must be idempotent: If some failure occurs in Flink during commit phase, Flink will restart
/// from previous checkpoint and re-attempt to commit all committables. Thus, some or all committables may
/// have already been committed. These <see cref="Committer.ICommitRequest{TCommittable}"/>s must not change
/// the external system and implementers are asked to call
/// <see cref="Committer.ICommitRequest{TCommittable}.SignalAlreadyCommitted"/>.</para>
/// </summary>
/// <typeparam name="TCommittable">The type of information needed to commit the staged data.</typeparam>
[Public]
public interface ICommitter<TCommittable> : IDisposable
{
    /// <summary>
    /// Commit the given collection of requests.
    /// </summary>
    /// <param name="committables">A collection of commit requests staged by the sink writer.</param>
    /// <exception cref="IOException">Thrown for reasons that may yield a complete restart of the
    /// job.</exception>
    void Commit(ICollection<Committer.ICommitRequest<TCommittable>> committables);
}
