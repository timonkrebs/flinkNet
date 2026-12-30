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

using FlinkNet.Core.Fs;
using Path = FlinkNet.Core.Fs.Path;

namespace FlinkNet.Runtime.State.Filesystem;

/// <summary>A storage location for checkpoints on a file system.</summary>
public class FsCheckpointStorageLocation : FsCheckpointStreamFactory, ICheckpointStorageLocation
{
    private readonly int _fileStateSizeThreshold;

    private readonly int _writeBufferSize;

    /// <param name="fileSystem">The filesystem to write to.</param>
    /// <param name="checkpointDir">The directory for checkpoint exclusive state data.</param>
    /// <param name="sharedStateDir">The directory for shared checkpoint data.</param>
    /// <param name="taskOwnedStateDir">The directory for data that belongs to the tasks.</param>
    /// <param name="reference">The reference to this location.</param>
    /// <param name="fileStateSizeThreshold">State up to this size will be stored as part of the metadata,
    /// rather than in files</param>
    /// <param name="writeBufferSize">The write buffer size.</param>
    public FsCheckpointStorageLocation(
        FileSystem fileSystem,
        Path checkpointDir,
        Path sharedStateDir,
        Path taskOwnedStateDir,
        CheckpointStorageLocationReference reference,
        int fileStateSizeThreshold,
        int writeBufferSize)
        : base(fileSystem, checkpointDir, sharedStateDir, fileStateSizeThreshold, writeBufferSize)
    {
        ArgumentNullException.ThrowIfNull(taskOwnedStateDir);
        ArgumentNullException.ThrowIfNull(reference);
        FileSystem = fileSystem;
        CheckpointDirectory = checkpointDir;
        SharedStateDirectory = sharedStateDir;
        TaskOwnedStateDirectory = taskOwnedStateDir;
        LocationReference = reference;
        MetadataFilePath = new Path(checkpointDir, AbstractFsCheckpointStorageAccess.MetadataFileName);
        _fileStateSizeThreshold = fileStateSizeThreshold;
        _writeBufferSize = writeBufferSize;
    }

    public Path CheckpointDirectory { get; }

    public Path SharedStateDirectory { get; }

    public Path TaskOwnedStateDirectory { get; }

    public Path MetadataFilePath { get; }

    /// <inheritdoc/>
    public CheckpointStorageLocationReference LocationReference { get; }

    internal FileSystem FileSystem { get; }

    /// <inheritdoc/>
    public CheckpointMetadataOutputStream CreateMetadataOutputStream() =>
        new FsCheckpointMetadataOutputStream(FileSystem, MetadataFilePath, CheckpointDirectory);

    /// <inheritdoc/>
    public void DisposeOnFailure() =>
        // on a failure, no chunk in the checkpoint directory needs to be saved, so we can drop it as a whole
        FileSystem.Delete(CheckpointDirectory, recursive: true);

    public override string ToString() =>
        $"FsCheckpointStorageLocation {{fileSystem={FileSystem}, checkpointDirectory={CheckpointDirectory}, "
            + $"sharedStateDirectory={SharedStateDirectory}, "
            + $"taskOwnedStateDirectory={TaskOwnedStateDirectory}, metadataFilePath={MetadataFilePath}, "
            + $"reference={LocationReference}, fileStateSizeThreshold={_fileStateSizeThreshold}, "
            + $"writeBufferSize={_writeBufferSize}}}";
}
