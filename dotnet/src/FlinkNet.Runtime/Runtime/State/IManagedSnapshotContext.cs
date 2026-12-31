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

namespace FlinkNet.Runtime.State;

/// <summary>This interface provides a context in which operators that use managed state (i.e. state that is
/// managed by state backends) can perform a snapshot. As snapshots of the backends themselves are taken by
/// the system, this interface mainly provides meta information about the checkpoint.</summary>
[PublicEvolving]
public interface IManagedSnapshotContext
{
    /// <summary>
    /// The ID of the checkpoint for which the snapshot is taken.
    ///
    /// <para>The checkpoint ID is guaranteed to be strictly monotonously increasing across checkpoints. For
    /// two completed checkpoints <i>A</i> and <i>B</i>, <c>ID_B > ID_A</c> means that checkpoint <i>B</i>
    /// subsumes checkpoint <i>A</i>, i.e., checkpoint <i>B</i> contains a later state than checkpoint
    /// <i>A</i>.</para>
    /// </summary>
    long CheckpointId { get; }

    /// <summary>The timestamp (wall clock time) when the master node triggered the checkpoint for which the
    /// state snapshot is taken.</summary>
    long CheckpointTimestamp { get; }
}
