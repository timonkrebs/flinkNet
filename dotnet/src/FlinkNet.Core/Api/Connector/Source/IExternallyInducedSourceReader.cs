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

namespace FlinkNet.Api.Connector.Source;

/// <summary>
/// Sources that implement this interface delay checkpoints when receiving a trigger message from the
/// checkpoint coordinator to the point when their input data/events indicate that a checkpoint should be
/// triggered.
///
/// <para>The reader tells the Flink runtime that a checkpoint needs to be made by returning a checkpoint ID
/// when <see cref="ShouldTriggerCheckpoint"/> is invoked.</para>
///
/// <para>The implementations typically work together with the
/// <see cref="ISplitEnumerator{TSplit, TCheckpoint}"/> which informs the external system to trigger a
/// checkpoint. The external system also needs to forward the checkpoint ID to the source, so the source knows
/// which checkpoint to trigger.</para>
///
/// <para><b>Important:</b> It is crucial that all parallel source tasks trigger their checkpoints at roughly
/// the same time. Otherwise this leads to performance issues due to long checkpoint alignment phases or large
/// alignment data snapshots.</para>
/// </summary>
/// <typeparam name="T">The type of records produced by the source.</typeparam>
/// <typeparam name="TSplit">The type of splits handled by the source.</typeparam>
[Experimental]
[PublicEvolving]
public interface IExternallyInducedSourceReader<T, TSplit> : ISourceReader<T, TSplit>
    where TSplit : ISourceSplit
{
    /// <summary>
    /// A method that informs the Flink runtime whether a checkpoint should be triggered on this source.
    ///
    /// <para>This method is invoked when the previous <see cref="ISourceReader{T, TSplit}.PollNext"/> returns
    /// <see cref="InputStatus.NothingAvailable"/>, to check if the source needs to be checkpointed.</para>
    ///
    /// <para>If a checkpoint ID is returned, a checkpoint will be triggered on this source reader. Otherwise,
    /// Flink runtime will continue to process the records.</para>
    /// </summary>
    /// <returns>The ID of a checkpoint that Flink runtime should take, or null.</returns>
    long? ShouldTriggerCheckpoint();
}
