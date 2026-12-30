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
using FlinkNet.Runtime.State.Filesystem;
using Path = FlinkNet.Core.Fs.Path;

namespace FlinkNet.Runtime.State.Memory;

/// <summary>A checkpoint storage location for the <see cref="MemCheckpointStreamFactory"/> when it durably
/// persists the metadata in a file system.</summary>
public class PersistentMetadataCheckpointStorageLocation
    : MemCheckpointStreamFactory, ICheckpointStorageLocation
{
    private readonly FileSystem _fileSystem;

    private readonly Path _checkpointDirectory;

    private readonly Path _metadataFilePath;

    /// <summary>Creates a checkpoint storage persists metadata to a file system and stores state in line in
    /// state handles with the metadata.</summary>
    /// <param name="fileSystem">The file system to which the metadata will be written.</param>
    /// <param name="checkpointDir">The directory where the checkpoint metadata will be written.</param>
    /// <param name="maxStateSize">The maximal size of the serialized state</param>
    public PersistentMetadataCheckpointStorageLocation(
        FileSystem fileSystem, Path checkpointDir, int maxStateSize)
        : base(maxStateSize)
    {
        ArgumentNullException.ThrowIfNull(fileSystem);
        ArgumentNullException.ThrowIfNull(checkpointDir);
        _fileSystem = fileSystem;
        _checkpointDirectory = checkpointDir;
        _metadataFilePath = new Path(checkpointDir, AbstractFsCheckpointStorageAccess.MetadataFileName);
    }

    /// <inheritdoc/>
    public CheckpointMetadataOutputStream CreateMetadataOutputStream() =>
        new FsCheckpointMetadataOutputStream(_fileSystem, _metadataFilePath, _checkpointDirectory);

    /// <inheritdoc/>
    public void DisposeOnFailure() =>
        // on a failure, no chunk in the checkpoint directory needs to be saved, so we can drop it as a whole
        _fileSystem.Delete(_checkpointDirectory, recursive: true);

    /// <inheritdoc/>
    public CheckpointStorageLocationReference LocationReference => CheckpointStorageLocationReference.Default;
}
