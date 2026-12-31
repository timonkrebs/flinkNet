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

namespace FlinkNet.Runtime.State;

/// <summary>Interface to deal with state snapshot and restore of state.</summary>
[Internal]
public interface IStateSnapshotRestore
{
    /// <summary>Returns a snapshot of the state.</summary>
    IStateSnapshot StateSnapshot();

    /// <summary>This method returns a <see cref="IStateSnapshotKeyGroupReader"/> that can be used to restore
    /// the state on a per-key-group basis. This method tries to return a reader for the given version
    /// hint.</summary>
    /// <param name="readVersionHint">the required version of the state to read.</param>
    /// <returns>a reader that reads state by key-groups, for the given read version.</returns>
    IStateSnapshotKeyGroupReader KeyGroupReader(int readVersionHint);
}

/// <summary>Interface for state de-serialization by key-group.</summary>
[Internal]
public interface IStateSnapshotKeyGroupReader
{
    /// <summary>Read the data for the specified key-group from the input.</summary>
    /// <param name="input">the input</param>
    /// <param name="keyGroupId">the key-group to read</param>
    /// <exception cref="IOException">on read related problems</exception>
    void ReadMappingsInKeyGroup(IDataInputView input, int keyGroupId);
}
