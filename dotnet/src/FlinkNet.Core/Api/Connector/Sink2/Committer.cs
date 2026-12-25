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

/// <summary>The members of Java's <c>Committer</c> that do not belong to one committer.</summary>
[Public]
public static class Committer
{
    /// <summary>
    /// A request to commit a specific committable.
    /// </summary>
    /// <typeparam name="TCommittable">The type of information needed to commit the staged data.</typeparam>
    [Public]
    public interface ICommitRequest<TCommittable>
    {
        /// <summary>The committable.</summary>
        TCommittable Committable { get; }

        /// <summary>How many times this particular committable has been retried. Starts at 0 for the first
        /// attempt.</summary>
        int NumberOfRetries { get; }

        /// <summary>
        /// The commit failed for known reason and should not be retried.
        ///
        /// <para>Currently calling this method only logs the error, discards the committable and continues.
        /// In the future the behaviour might be configurable.</para>
        /// </summary>
        void SignalFailedWithKnownReason(Exception e);

        /// <summary>
        /// The commit failed for unknown reason and should not be retried.
        ///
        /// <para>Currently calling this method fails the job. In the future the behaviour might be
        /// configurable.</para>
        /// </summary>
        void SignalFailedWithUnknownReason(Exception e);

        /// <summary>The commit failed for a retriable reason. If the sink supports a retry maximum, this may
        /// permanently fail after reaching that maximum. Else the committable will be retried as long as this
        /// method is invoked after each attempt.</summary>
        void RetryLater();

        /// <summary>Updates the underlying committable and retries later (see <see cref="RetryLater"/> for a
        /// description). This method can be used if a committable partially succeeded.</summary>
        void UpdateAndRetryLater(TCommittable committable);

        /// <summary>Signals that a committable is skipped as it was committed already in a previous run.
        /// Using this method is optional but eases bookkeeping and debugging. It also serves as a code
        /// documentation for the branches dealing with recovery.</summary>
        void SignalAlreadyCommitted();
    }
}
