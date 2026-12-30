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

namespace FlinkNet.Runtime.Checkpoint;

/// <summary>The type of checkpoint to perform.</summary>
public interface ISnapshotType
{
    bool IsSavepoint { get; }

    string Name { get; }

    SharingFilesStrategy SharingFilesStrategy { get; }
}

/// <summary>Defines what files can be shared across snapshots.</summary>
public enum SharingFilesStrategy
{
    /// <summary>The current snapshot can share files with previous snapshots, and new snapshots can use files
    /// of the current snapshot.</summary>
    ForwardBackward,

    /// <summary>Later snapshots can share files with the current snapshot.</summary>
    Forward,

    /// <summary>The current snapshot can not use files of older ones, and future snapshots can not use files
    /// of the current one.</summary>
    NoSharing,
}
