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

namespace FlinkNet.Api.Connector.Source.Util.RateLimit;

/// <summary>
/// The interface to rate limit execution of methods. Rate limiters are not thread-safe.
/// </summary>
/// <typeparam name="TSplit">The type of the source splits.</typeparam>
[PublicEvolving]
public interface IRateLimiter<in TSplit>
    where TSplit : ISourceSplit
{
    /// <summary>Returns a task that is completed once another event would not exceed the rate limit. For
    /// correct functioning, the next invocation of this method should only happen after the previously
    /// returned task has been completed.</summary>
    Task Acquire() => Acquire(1);

    /// <summary>
    /// Returns a task that is completed once other events would not exceed the rate limit. For correct
    /// functioning, the next invocation of this method should only happen after the previously returned task
    /// has been completed.
    /// </summary>
    /// <param name="numberOfEvents">The number of events.</param>
    Task Acquire(int numberOfEvents);

    /// <summary>
    /// Notifies this rate limiter that the checkpoint with the given <paramref name="checkpointId"/>
    /// completed and was committed. Makes it possible to implement rate limiters that control data emission
    /// per checkpoint cycle.
    /// </summary>
    /// <param name="checkpointId">The ID of the checkpoint that has been completed.</param>
    void NotifyCheckpointComplete(long checkpointId)
    {
    }

    /// <summary>
    /// Notifies this rate limiter that a new split has been added. For correct functioning, this method
    /// should only be invoked after the returned task of the previous <see cref="Acquire(int)"/> method
    /// invocation has been completed.
    /// </summary>
    /// <param name="split">The split that has been added.</param>
    void NotifyAddingSplit(TSplit split)
    {
    }
}
