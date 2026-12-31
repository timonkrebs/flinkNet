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
using Path = FlinkNet.Core.Fs.Path;

namespace FlinkNet.Runtime.State.Filesystem;

/// <summary>An implementation of durable checkpoint storage to file systems.</summary>
public class FsCheckpointStorageAccess : AbstractFsCheckpointStorageAccess
{
    private readonly int _fileSizeThreshold;

    private readonly int _writeBufferSize;

    /// <param name="fs">The file system to write to.</param>
    /// <param name="checkpointBaseDirectory">The directory of all jobs.</param>
    /// <param name="defaultSavepointDirectory">The default location for savepoints, or null, if none is
    /// set.</param>
    /// <param name="createCheckpointSubDirs">Whether to create sub-directory with name of jobId.</param>
    /// <param name="jobId">The ID of the job that writes the checkpoints.</param>
    /// <param name="fileSizeThreshold">State up to this size will be stored as part of the metadata, rather
    /// than in files</param>
    /// <param name="writeBufferSize">The write buffer size.</param>
    public FsCheckpointStorageAccess(
        FileSystem fs,
        Path checkpointBaseDirectory,
        Path? defaultSavepointDirectory,
        bool createCheckpointSubDirs,
        JobID jobId,
        int fileSizeThreshold,
        int writeBufferSize)
        : base(jobId, defaultSavepointDirectory)
    {
        ArgumentNullException.ThrowIfNull(fs);
        ArgumentNullException.ThrowIfNull(checkpointBaseDirectory);
        ArgumentOutOfRangeException.ThrowIfNegative(fileSizeThreshold);
        ArgumentOutOfRangeException.ThrowIfNegative(writeBufferSize);

        FileSystem = fs;
        CheckpointsDirectory = createCheckpointSubDirs
            ? GetCheckpointDirectoryForJob(checkpointBaseDirectory, jobId)
            : checkpointBaseDirectory;
        SharedStateDirectory = new Path(CheckpointsDirectory, CheckpointSharedStateDir);
        TaskOwnedStateDirectory = new Path(CheckpointsDirectory, CheckpointTaskOwnedStateDir);
        _fileSizeThreshold = fileSizeThreshold;
        _writeBufferSize = writeBufferSize;
    }

    /// <inheritdoc cref="FsCheckpointStorageAccess(FileSystem, Path, Path, bool, JobID, int, int)"/>
    public FsCheckpointStorageAccess(
        Path checkpointBaseDirectory,
        Path? defaultSavepointDirectory,
        bool createCheckpointSubDirs,
        JobID jobId,
        int fileSizeThreshold,
        int writeBufferSize)
        : this(
            checkpointBaseDirectory.GetFileSystem(),
            checkpointBaseDirectory,
            defaultSavepointDirectory,
            createCheckpointSubDirs,
            jobId,
            fileSizeThreshold,
            writeBufferSize)
    {
    }

    /// <inheritdoc cref="FsCheckpointStorageAccess(FileSystem, Path, Path, bool, JobID, int, int)"/>
    public FsCheckpointStorageAccess(
        Path checkpointBaseDirectory,
        Path? defaultSavepointDirectory,
        JobID jobId,
        int fileSizeThreshold,
        int writeBufferSize)
        : this(
            checkpointBaseDirectory,
            defaultSavepointDirectory,
            createCheckpointSubDirs: true,
            jobId,
            fileSizeThreshold,
            writeBufferSize)
    {
    }

    public Path CheckpointsDirectory { get; }

    public Path SharedStateDirectory { get; }

    public FileSystem FileSystem { get; }

    protected Path TaskOwnedStateDirectory { get; }

    /// <inheritdoc/>
    public override bool SupportsHighlyAvailableStorage => true;

    /// <inheritdoc/>
    public override void InitializeBaseLocationsForCheckpoint()
    {
        if (!FileSystem.Mkdirs(SharedStateDirectory))
        {
            throw new IOException("Failed to create directory for shared state: " + SharedStateDirectory);
        }

        if (!FileSystem.Mkdirs(TaskOwnedStateDirectory))
        {
            throw new IOException(
                "Failed to create directory for task owned state: " + TaskOwnedStateDirectory);
        }
    }

    /// <inheritdoc/>
    public override ICheckpointStorageLocation InitializeLocationForCheckpoint(long checkpointId)
    {
        if (checkpointId < 0)
        {
            throw new ArgumentException($"Illegal negative checkpoint id: {checkpointId}.");
        }

        // prepare all the paths needed for the checkpoints
        Path checkpointDir = CreateCheckpointDirectory(CheckpointsDirectory, checkpointId);

        // create the checkpoint exclusive directory
        FileSystem.Mkdirs(checkpointDir);

        return NewLocation(checkpointDir, CheckpointStorageLocationReference.Default);
    }

    /// <inheritdoc/>
    public override ICheckpointStreamFactory ResolveCheckpointStorageLocation(
        long checkpointId, CheckpointStorageLocationReference reference)
    {
        if (reference.IsDefaultReference)
        {
            // default reference, construct the default location for that particular checkpoint
            return NewLocation(CreateCheckpointDirectory(CheckpointsDirectory, checkpointId), reference);
        }

        // location encoded in the reference
        Path path = DecodePathFromReference(reference);
        return NewSavepointLocation(path.GetFileSystem(), path, reference);
    }

    /// <inheritdoc/>
    public override CheckpointStateOutputStream CreateTaskOwnedStateStream() =>
        // as the comment of ICheckpointStorageWorkerView.CreateTaskOwnedStateStream said we may change into
        // shared state, so we use absolute paths as for CheckpointedStateScope.Shared here.
        new FsCheckpointStreamFactory.FsCheckpointStateOutputStream(
            TaskOwnedStateDirectory,
            FileSystem,
            Math.Max(_writeBufferSize, _fileSizeThreshold),
            _fileSizeThreshold);

    /// <inheritdoc/>
    protected override ICheckpointStorageLocation CreateSavepointLocation(FileSystem fs, Path location) =>
        NewSavepointLocation(fs, location, EncodePathAsReference(location));

    private FsCheckpointStorageLocation NewLocation(
        Path checkpointDir, CheckpointStorageLocationReference reference) =>
        new(
            FileSystem,
            checkpointDir,
            SharedStateDirectory,
            TaskOwnedStateDirectory,
            reference,
            _fileSizeThreshold,
            _writeBufferSize);

    private FsCheckpointStorageLocation NewSavepointLocation(
        FileSystem fs, Path location, CheckpointStorageLocationReference reference) =>
        new(fs, location, location, location, reference, _fileSizeThreshold, _writeBufferSize);
}
