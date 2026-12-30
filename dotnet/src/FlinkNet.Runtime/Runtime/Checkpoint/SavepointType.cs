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

using FlinkNet.Core.Execution;

namespace FlinkNet.Runtime.Checkpoint;

/// <summary>The type of checkpoint to perform.</summary>
public sealed class SavepointType : ISnapshotType
{
    private SavepointType(
        string name, PostCheckpointAction postCheckpointAction, SavepointFormatType formatType)
    {
        Name = name;
        PostCheckpointAction = postCheckpointAction;
        FormatType = formatType;
    }

    public bool IsSavepoint => true;

    public bool IsSynchronous => PostCheckpointAction != PostCheckpointAction.None;

    public PostCheckpointAction PostCheckpointAction { get; }

    public bool ShouldAdvanceToEndOfTime => ShouldDrain;

    public bool ShouldDrain => PostCheckpointAction == PostCheckpointAction.Terminate;

    public bool ShouldIgnoreEndOfInput => PostCheckpointAction == PostCheckpointAction.Suspend;

    public string Name { get; }

    public SavepointFormatType FormatType { get; }

    public SharingFilesStrategy SharingFilesStrategy => SharingFilesStrategy.NoSharing;

    public static SavepointType Savepoint(SavepointFormatType formatType) =>
        new("Savepoint", PostCheckpointAction.None, formatType);

    public static SavepointType Terminate(SavepointFormatType formatType) =>
        new("Terminate Savepoint", PostCheckpointAction.Terminate, formatType);

    public static SavepointType Suspend(SavepointFormatType formatType) =>
        new("Suspend Savepoint", PostCheckpointAction.Suspend, formatType);

    public override bool Equals(object? obj) =>
        obj is SavepointType that
            && PostCheckpointAction == that.PostCheckpointAction
            && FormatType == that.FormatType;

    public override int GetHashCode() => HashCode.Combine(PostCheckpointAction, FormatType);

    public override string ToString() =>
        "SavepointType{"
            + "name='"
            + Name
            + '\''
            + ", postCheckpointAction="
            + PostCheckpointAction
            + ", formatType="
            + FormatType
            + '}';
}

/// <summary>What's the intended action after the checkpoint (relevant for stopping with savepoint).</summary>
public enum PostCheckpointAction
{
    None,
    Suspend,
    Terminate,
}
