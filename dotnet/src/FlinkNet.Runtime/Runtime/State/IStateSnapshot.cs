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
using FlinkNet.Core.Memory;
using FlinkNet.Runtime.State.Metainfo;

namespace FlinkNet.Runtime.State;

/// <summary>
/// General interface for state snapshots that should be written partitioned by key-groups. All snapshots
/// should be released after usage. This interface outlines the asynchronous snapshot life-cycle, which
/// typically looks as follows. In the synchronous part of a checkpoint, an instance of
/// <see cref="IStateSnapshot"/> is produced for a state and captures the state at this point in time. Then,
/// in the asynchronous part of the checkpoint, the user calls <see cref="GetKeyGroupWriter"/> to ensure that
/// the snapshot is partitioned into key-groups. For state that is already partitioned, this can be a NOP. The
/// returned <see cref="IStateKeyGroupWriter"/> can be used by the caller to write the state by key-group. As
/// a last step, when the state is completely written, the user calls <see cref="Release"/>.
/// </summary>
[Internal]
public interface IStateSnapshot
{
    /// <summary>A snapshot of the state's meta data.</summary>
    StateMetaInfoSnapshot MetaInfoSnapshot { get; }

    /// <summary>This method returns <see cref="IStateKeyGroupWriter"/> and should be called in the
    /// asynchronous part of the snapshot.</summary>
    IStateKeyGroupWriter GetKeyGroupWriter();

    /// <summary>Release the snapshot. All snapshots should be released when they are no longer used because
    /// some implementation can only release resources after a release. Produced
    /// <see cref="IStateKeyGroupWriter"/> should no longer be used after calling this method.</summary>
    void Release();
}

/// <summary>Interface for writing a snapshot that is partitioned into key-groups.</summary>
[Internal]
public interface IStateKeyGroupWriter
{
    /// <summary>Writes the data for the specified key-group to the output. You must call
    /// <see cref="IStateSnapshot.GetKeyGroupWriter"/> once before first calling this method.</summary>
    /// <param name="output">the output.</param>
    /// <param name="keyGroupId">the key-group to write.</param>
    /// <exception cref="IOException">on write-related problems.</exception>
    void WriteStateInKeyGroup(IDataOutputView output, int keyGroupId);
}
