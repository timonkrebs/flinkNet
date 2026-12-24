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

namespace FlinkNet.Api.Common.State;

/// <summary>
/// The internal checkpoint listener add another <see cref="NotifyCheckpointSubsumed"/> interface for
/// internal usage.
/// </summary>
[Internal]
public interface IInternalCheckpointListener : ICheckpointListener
{
    /// <summary>
    /// This method is called as a notification once a distributed checkpoint has been subsumed.
    ///
    /// <para>These notifications are "best effort", meaning they can sometimes be skipped.</para>
    ///
    /// <para>This method is very rarely necessary to implement. The "best effort" guarantee, together
    /// with the fact that this method should not result in discarding any data (per the "Checkpoint
    /// Subsuming Contract") means it is mainly useful for earlier cleanups of auxiliary
    /// resources.</para>
    /// </summary>
    /// <param name="checkpointId">The ID of the checkpoint that has been subsumed.</param>
    /// <exception cref="Exception">This method can propagate exceptions, which leads to a
    /// failure/recovery for the task or job.</exception>
    void NotifyCheckpointSubsumed(long checkpointId);
}
