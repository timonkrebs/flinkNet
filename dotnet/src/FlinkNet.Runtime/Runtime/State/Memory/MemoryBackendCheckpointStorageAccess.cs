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

using FlinkNet.Api.Common;
using FlinkNet.Core.Fs;
using FlinkNet.Runtime.State.Filesystem;
using Path = FlinkNet.Core.Fs.Path;

namespace FlinkNet.Runtime.State.Memory;

/// <summary>An implementation of a checkpoint storage for the
/// <see cref="Storage.JobManagerCheckpointStorage"/>. Depending on whether this is created with a checkpoint
/// location, the setup supports durable checkpoints (durable metadata) or not.</summary>
public class MemoryBackendCheckpointStorageAccess : AbstractFsCheckpointStorageAccess
{
    /// <summary>The file system to persist the checkpoints to. Null if this does not durably persist
    /// checkpoints.</summary>
    private readonly FileSystem? _fileSystem;

    /// <summary>Creates a new storage.</summary>
    /// <param name="jobId">The ID of the job writing the checkpoints.</param>
    /// <param name="checkpointsBaseDirectory">The directory to write checkpoints to. May be null, in which
    /// case this storage does not support durable persistence.</param>
    /// <param name="defaultSavepointLocation">The default savepoint directory, or null, if none is
    /// set.</param>
    /// <param name="createCheckpointSubDirs">Whether to create sub-directory with name of jobId.</param>
    /// <param name="maxStateSize">The maximum size of each individual piece of state.</param>
    /// <exception cref="IOException">Thrown if a checkpoint base directory is given configured and its file
    /// system cannot be accessed.</exception>
    public MemoryBackendCheckpointStorageAccess(
        JobID jobId,
        Path? checkpointsBaseDirectory,
        Path? defaultSavepointLocation,
        bool createCheckpointSubDirs,
        int maxStateSize)
        : base(jobId, defaultSavepointLocation)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxStateSize);
        MaxStateSize = maxStateSize;

        if (checkpointsBaseDirectory is not null)
        {
            _fileSystem = checkpointsBaseDirectory.GetFileSystem();
            CheckpointsDirectory = createCheckpointSubDirs
                ? GetCheckpointDirectoryForJob(checkpointsBaseDirectory, jobId)
                : checkpointsBaseDirectory;
        }
    }

    /// <summary>The size (in bytes) that a individual chunk of state may have at most.</summary>
    public int MaxStateSize { get; }

    /// <summary>The target directory for checkpoints (here metadata files only). Null, if not
    /// configured.</summary>
    internal Path? CheckpointsDirectory { get; }

    /// <inheritdoc/>
    public override bool SupportsHighlyAvailableStorage => CheckpointsDirectory is not null;

    /// <inheritdoc/>
    public override void InitializeBaseLocationsForCheckpoint()
    {
        // since the directory of a checkpoint under 'CheckpointsDirectory' would be created when calling
        // InitializeLocationForCheckpoint, we could also avoid to call Mkdirs for the 'CheckpointsDirectory'
        // here.
    }

    /// <inheritdoc/>
    public override ICheckpointStorageLocation InitializeLocationForCheckpoint(long checkpointId)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(checkpointId);

        if (CheckpointsDirectory is not null)
        {
            // configured for durable metadata
            // prepare all the paths needed for the checkpoints
            Path checkpointDir = CreateCheckpointDirectory(CheckpointsDirectory, checkpointId);

            // create the checkpoint exclusive directory
            _fileSystem!.Mkdirs(checkpointDir);

            return new PersistentMetadataCheckpointStorageLocation(_fileSystem, checkpointDir, MaxStateSize);
        }

        // no durable metadata - typical in IDE or test setup case
        return new NonPersistentMetadataCheckpointStorageLocation(MaxStateSize);
    }

    /// <inheritdoc/>
    public override ICheckpointStreamFactory ResolveCheckpointStorageLocation(
        long checkpointId, CheckpointStorageLocationReference reference) =>
        // no matter where the checkpoint goes, we always return the storage location that stores state inline
        // with the state handles.
        new MemCheckpointStreamFactory(MaxStateSize);

    /// <inheritdoc/>
    public override CheckpointStateOutputStream CreateTaskOwnedStateStream() =>
        new MemCheckpointStreamFactory.MemoryCheckpointOutputStream(MaxStateSize);

    /// <inheritdoc/>
    protected override ICheckpointStorageLocation CreateSavepointLocation(FileSystem fs, Path location) =>
        new PersistentMetadataCheckpointStorageLocation(fs, location, MaxStateSize);

    public override string ToString() =>
        $"MemoryBackendCheckpointStorage {{checkpointsDirectory={CheckpointsDirectory}, "
            + $"fileSystem={_fileSystem}, maxStateSize={MaxStateSize}}}";
}
