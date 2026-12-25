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

using System.Runtime.Serialization;
using FlinkNet.Annotations;
using FlinkNet.Api.Common;

namespace FlinkNet.Configuration;

/// <summary>Cleanup behaviour for externalized checkpoints when the job is cancelled.</summary>
[PublicEvolving]
public enum ExternalizedCheckpointRetention
{
    /// <summary>
    /// Delete externalized checkpoints on job cancellation.
    ///
    /// <para>All checkpoint state will be deleted when you cancel the owning job, both the meta data and
    /// actual program state. Therefore, you cannot resume from externalized checkpoints after the job has
    /// been cancelled.</para>
    ///
    /// <para>Note that checkpoint state is always kept if the job terminates with state
    /// <see cref="JobStatus.Failed"/>.</para>
    /// </summary>
    [EnumMember(Value = "DELETE_ON_CANCELLATION")]
    [EnumDescription(
        "Checkpoint state is only kept when the owning job fails. It is deleted if the job is cancelled.")]
    DeleteOnCancellation,

    /// <summary>
    /// Retain externalized checkpoints on job cancellation.
    ///
    /// <para>All checkpoint state is kept when you cancel the owning job. You have to manually delete both
    /// the checkpoint meta data and actual program state after cancelling the job.</para>
    ///
    /// <para>Note that checkpoint state is always kept if the job terminates with state
    /// <see cref="JobStatus.Failed"/>.</para>
    /// </summary>
    [EnumMember(Value = "RETAIN_ON_CANCELLATION")]
    [EnumDescription("Checkpoint state is kept when the owning job is cancelled or fails.")]
    RetainOnCancellation,

    /// <summary>Externalized checkpoints are disabled completely.</summary>
    [EnumMember(Value = "NO_EXTERNALIZED_CHECKPOINTS")]
    [EnumDescription("Externalized checkpoints are disabled.")]
    NoExternalizedCheckpoints,
}

/// <summary>Methods of <see cref="ExternalizedCheckpointRetention"/>.</summary>
[PublicEvolving]
public static class ExternalizedCheckpointRetentions
{
    /// <summary>Returns whether persistent checkpoints shall be discarded on cancellation of the
    /// job.</summary>
    /// <returns><c>true</c> if persistent checkpoints shall be discarded on cancellation of the
    /// job.</returns>
    public static bool DeleteOnCancellation(this ExternalizedCheckpointRetention retention) =>
        retention == ExternalizedCheckpointRetention.DeleteOnCancellation;
}
