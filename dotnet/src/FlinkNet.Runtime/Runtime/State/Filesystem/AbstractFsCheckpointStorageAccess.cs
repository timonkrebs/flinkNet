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

using System.Security.Cryptography;
using System.Text;
using FlinkNet.Annotations;
using FlinkNet.Api.Common;
using FlinkNet.Core.Fs;
using Path = FlinkNet.Core.Fs.Path;

namespace FlinkNet.Runtime.State.Filesystem;

/// <summary>
/// An implementation of durable checkpoint storage to file systems.
///
/// <para><b>Checkpoint layout.</b> The checkpoint storage is configured with a base directory and persists
/// the checkpoint data of specific checkpoints in specific subdirectories. For example, if the base directory
/// was set to <c>hdfs://namenode:port/flink-checkpoints/</c>, the state backend will create a subdirectory
/// with the job's ID that will contain the actual checkpoints:
/// <c>hdfs://namenode:port/flink-checkpoints/1b080b6e710aabbef8993ab18c6de98b</c></para>
///
/// <para>Each checkpoint individually will store all its files in a subdirectory that includes the checkpoint
/// number, such as
/// <c>hdfs://namenode:port/flink-checkpoints/1b080b6e710aabbef8993ab18c6de98b/chk-17/</c>.</para>
///
/// <para><b>Savepoint layout.</b> A savepoint that is set to be stored in path
/// <c>hdfs://namenode:port/flink-savepoints/</c>, will create a subdirectory <c>savepoint-jobId(0,
/// 6)-randomDigits</c> in which it stores all savepoint data. The random digits are added as "entropy" to
/// avoid directory collisions.</para>
///
/// <para><b>Metadata file.</b> A completed checkpoint writes its metadata into a file
/// '<see cref="MetadataFileName"/>'.</para>
/// </summary>
public abstract class AbstractFsCheckpointStorageAccess : ICheckpointStorageAccess
{
    /// <summary>The prefix of the directory containing the data exclusive to a checkpoint.</summary>
    public const string CheckpointDirPrefix = "chk-";

    /// <summary>The name of the directory for shared checkpoint state.</summary>
    public const string CheckpointSharedStateDir = "shared";

    /// <summary>The name of the directory for state not owned/released by the master, but by the
    /// TaskManagers.</summary>
    public const string CheckpointTaskOwnedStateDir = "taskowned";

    /// <summary>The name of the metadata files in checkpoints / savepoints.</summary>
    public const string MetadataFileName = "_metadata";

    /// <summary>The magic number that is put in front of any reference.</summary>
    private static ReadOnlySpan<byte> ReferenceMagicNumber => [0x05, 0x5F, 0x3F, 0x18];

    private readonly JobID _jobId;

    /// <summary>Creates a new checkpoint storage.</summary>
    /// <param name="jobId">The ID of the job that writes the checkpoints.</param>
    /// <param name="defaultSavepointDirectory">The default location for savepoints, or null, if none is
    /// set.</param>
    protected AbstractFsCheckpointStorageAccess(JobID jobId, Path? defaultSavepointDirectory)
    {
        ArgumentNullException.ThrowIfNull(jobId);
        _jobId = jobId;
        DefaultSavepointDirectory = defaultSavepointDirectory;
    }

    /// <summary>The default directory for savepoints, or null, if none is set.</summary>
    public Path? DefaultSavepointDirectory { get; }

    /// <inheritdoc/>
    public abstract bool SupportsHighlyAvailableStorage { get; }

    /// <inheritdoc/>
    public bool HasDefaultSavepointLocation => DefaultSavepointDirectory is not null;

    /// <inheritdoc/>
    public ICompletedCheckpointStorageLocation ResolveCheckpoint(string externalPointer) =>
        ResolveCheckpointPointer(externalPointer);

    /// <inheritdoc/>
    public abstract void InitializeBaseLocationsForCheckpoint();

    /// <inheritdoc/>
    public abstract ICheckpointStorageLocation InitializeLocationForCheckpoint(long checkpointId);

    /// <summary>
    /// Creates a file system based storage location for a savepoint.
    ///
    /// <para>This methods implements the logic that decides which location to use (given optional parameters
    /// for a configured location and a location passed for this specific savepoint) and how to name and
    /// initialize the savepoint directory.</para>
    /// </summary>
    /// <param name="checkpointId">The ID (logical timestamp) of the savepoint's checkpoint.</param>
    /// <param name="externalLocationPointer">The target location pointer for the savepoint. Must be a valid
    /// path. Null, if none was supplied.</param>
    /// <returns>The checkpoint storage location for the savepoint.</returns>
    /// <exception cref="IOException">Thrown if the target directory could not be created.</exception>
    public ICheckpointStorageLocation InitializeLocationForSavepoint(
        long checkpointId, string? externalLocationPointer)
    {
        // determine where to write the savepoint to
        Path savepointBasePath =
            (externalLocationPointer is not null
                ? new Path(externalLocationPointer)
                : DefaultSavepointDirectory)
                ?? throw new ArgumentException(
                    "No savepoint location given and no default location configured.");

        // generate the savepoint directory
        FileSystem fs = savepointBasePath.GetFileSystem();
        string prefix = "savepoint-" + _jobId.ToString()[..6] + '-';

        Exception? latestException = null;
        for (int attempt = 0; attempt < 10; attempt++)
        {
            var path = new Path(
                savepointBasePath, prefix + RandomNumberGenerator.GetHexString(12, lowercase: true));
            try
            {
                if (fs.Mkdirs(path))
                {
                    // we make the path qualified, to make it independent of default schemes and authorities
                    return CreateSavepointLocation(fs, path.MakeQualified(fs));
                }
            }
            catch (Exception e)
            {
                latestException = e;
            }
        }

        throw new IOException(
            "Failed to create savepoint directory at " + savepointBasePath, latestException);
    }

    /// <summary>Creates the location of a savepoint in an existing directory.</summary>
    protected abstract ICheckpointStorageLocation CreateSavepointLocation(FileSystem fs, Path location);

    /// <inheritdoc/>
    public abstract ICheckpointStreamFactory ResolveCheckpointStorageLocation(
        long checkpointId, CheckpointStorageLocationReference reference);

    /// <inheritdoc/>
    public abstract CheckpointStateOutputStream CreateTaskOwnedStateStream();

    // ------------------------------------------------------------------------
    //  Creating and resolving paths
    // ------------------------------------------------------------------------

    /// <summary>Builds directory into which a specific job checkpoints, meaning the directory inside which it
    /// creates the checkpoint-specific subdirectories.</summary>
    /// <param name="baseCheckpointPath">The directory of all jobs</param>
    /// <param name="jobId">The ID of the job</param>
    /// <returns>The job's checkpoint directory</returns>
    protected static Path GetCheckpointDirectoryForJob(Path baseCheckpointPath, JobID jobId) =>
        new(baseCheckpointPath, jobId.ToString());

    /// <summary>Creates the directory path for the data exclusive to a specific checkpoint.</summary>
    /// <param name="baseDirectory">The base directory into which the job checkpoints.</param>
    /// <param name="checkpointId">The ID (logical timestamp) of the checkpoint.</param>
    protected static Path CreateCheckpointDirectory(Path baseDirectory, long checkpointId) =>
        new(baseDirectory, string.Create(null, $"{CheckpointDirPrefix}{checkpointId}"));

    /// <summary>Takes the given string (representing a pointer to a checkpoint) and resolves it to a file
    /// status for the checkpoint's metadata file.</summary>
    /// <param name="checkpointPointer">The pointer to resolve.</param>
    /// <returns>A state handle to checkpoint/savepoint's metadata.</returns>
    /// <exception cref="IOException">Thrown, if the pointer cannot be resolved, the file system not accessed,
    /// or the pointer points to a location that does not seem to be a checkpoint/savepoint.</exception>
    [Internal]
    public static FsCompletedCheckpointStorageLocation ResolveCheckpointPointer(string checkpointPointer)
    {
        ArgumentException.ThrowIfNullOrEmpty(checkpointPointer);

        // check if the pointer is in fact a valid file path
        Path path;
        try
        {
            path = new Path(checkpointPointer);
        }
        catch (Exception e)
        {
            throw new IOException(
                $"Checkpoint/savepoint path '{checkpointPointer}' is not a valid file URI. Either the "
                    + "pointer path is invalid, or the checkpoint was created by a different state backend.",
                e);
        }

        // check if the file system can be accessed
        FileSystem fs;
        try
        {
            fs = path.GetFileSystem();
        }
        catch (IOException e)
        {
            throw new IOException(
                $"Cannot access file system for checkpoint/savepoint path '{checkpointPointer}'.", e);
        }

        IFileStatus status;
        try
        {
            status = fs.GetFileStatus(path);
        }
        catch (FileNotFoundException)
        {
            throw new FileNotFoundException(
                $"Cannot find checkpoint or savepoint file/directory '{checkpointPointer}' on file system"
                    + $" '{fs.GetUri().Scheme}'.");
        }

        // if we are here, the file / directory exists
        Path checkpointDir;
        IFileStatus metadataFileStatus;

        // If this is a directory, we need to find the meta data file
        if (status.IsDir)
        {
            checkpointDir = status.Path;
            try
            {
                metadataFileStatus = fs.GetFileStatus(new Path(path, MetadataFileName));
            }
            catch (FileNotFoundException)
            {
                throw new FileNotFoundException(
                    $"Cannot find meta data file '{MetadataFileName}' in directory '{path}'. Please try to "
                        + "load the checkpoint/savepoint directly from the metadata file instead of the "
                        + "directory.");
            }
        }
        else
        {
            // this points to a file and we either do no name validation, or the name is actually correct, so
            // we can return the path
            metadataFileStatus = status;
            checkpointDir = status.Path.GetParent()!;
        }

        return new FsCompletedCheckpointStorageLocation(
            fs,
            checkpointDir,
            new FileStateHandle(metadataFileStatus.Path, metadataFileStatus.Len),
            checkpointDir.MakeQualified(fs).ToString());
    }

    // ------------------------------------------------------------------------
    //  Encoding / Decoding of References
    // ------------------------------------------------------------------------

    /// <summary>Encodes the given path as a reference in bytes. The path is encoded as a UTF-8 string and
    /// prepended as a magic number.</summary>
    /// <param name="path">The path to encode.</param>
    /// <returns>The location reference.</returns>
    public static CheckpointStorageLocationReference EncodePathAsReference(Path path) =>
        new([.. ReferenceMagicNumber, .. Encoding.UTF8.GetBytes(path.ToString())]);

    /// <summary>Decodes the given reference into a path. This method validates that the reference bytes start
    /// with the correct magic number (as written by <see cref="EncodePathAsReference"/>) and converts the
    /// remaining bytes back to a proper path.</summary>
    /// <param name="reference">The bytes representing the reference.</param>
    /// <returns>The path decoded from the reference.</returns>
    /// <exception cref="ArgumentException">Thrown, if the bytes do not represent a proper
    /// reference.</exception>
    public static Path DecodePathFromReference(CheckpointStorageLocationReference reference)
    {
        if (reference.IsDefaultReference)
        {
            throw new ArgumentException("Cannot decode default reference");
        }

        ReadOnlySpan<byte> bytes = reference.ReferenceBytes;
        if (bytes.Length <= ReferenceMagicNumber.Length)
        {
            throw new ArgumentException("Reference too short.");
        }
        if (!bytes.StartsWith(ReferenceMagicNumber))
        {
            throw new ArgumentException("Reference starts with the wrong magic number");
        }

        // convert to string and path
        try
        {
            return new Path(Encoding.UTF8.GetString(bytes[ReferenceMagicNumber.Length..]));
        }
        catch (Exception e)
        {
            throw new ArgumentException("Reference cannot be decoded to a path", e);
        }
    }
}
