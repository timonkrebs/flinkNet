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

namespace FlinkNet.Runtime.Checkpoint;

/// <summary>The type of checkpoint to perform.</summary>
[Internal]
public sealed class CheckpointType : ISnapshotType
{
    /// <summary>A checkpoint, full or incremental.</summary>
    public static readonly CheckpointType Checkpoint =
        new("Checkpoint", SharingFilesStrategy.ForwardBackward);

    public static readonly CheckpointType FullCheckpoint =
        new("Full Checkpoint", SharingFilesStrategy.Forward);

    private CheckpointType(string name, SharingFilesStrategy sharingFilesStrategy)
    {
        Name = name;
        SharingFilesStrategy = sharingFilesStrategy;
    }

    public bool IsSavepoint => false;

    public string Name { get; }

    public SharingFilesStrategy SharingFilesStrategy { get; }

    public override string ToString() =>
        "CheckpointType{"
            + "name='"
            + Name
            + '\''
            + ", sharingFilesStrategy="
            + SharingFilesStrategy
            + '}';
}
