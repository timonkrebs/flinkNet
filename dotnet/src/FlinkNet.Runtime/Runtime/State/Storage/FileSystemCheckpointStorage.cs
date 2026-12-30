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
using FlinkNet.Api.Common;
using FlinkNet.Configuration;
using FlinkNet.Runtime.State.Filesystem;
using Microsoft.Extensions.Logging;
using Path = FlinkNet.Core.Fs.Path;

namespace FlinkNet.Runtime.State.Storage;

/// <summary>
/// <see cref="FileSystemCheckpointStorage"/> checkpoints state as files to a file system.
///
/// <para>Each checkpoint individually will store all its files in a subdirectory that includes the checkpoint
/// number, such as <c>hdfs://namenode:port/flink-checkpoints/chk-17/</c>.</para>
///
/// <para><b>State Size Considerations.</b> This checkpoint storage stores small state chunks directly with
/// the metadata, to avoid creating many small files. The threshold for that is configurable. When increasing
/// this threshold, the size of the checkpoint metadata increases. The checkpoint metadata of all retained
/// completed checkpoints needs to fit into the JobManager's heap memory. This is typically not a problem,
/// unless the threshold <see cref="MinFileSizeThreshold"/> is increased significantly.</para>
///
/// <para><b>Persistence Guarantees.</b> Checkpoints from this checkpoint storage are as persistent and
/// available as filesystem that is written to. If the file system is a persistent distributed file system,
/// this checkpoint storage supports highly available setups. The backend additionally supports savepoints and
/// externalized checkpoints.</para>
///
/// <para><b>Configuration.</b> As for all checkpoint storage policies, this backend can either be configured
/// within the application (by creating the backend with the respective constructor parameters and setting it
/// on the execution environment) or by specifying it in the Flink configuration.</para>
///
/// <para>If the checkpoint storage was specified in the application, it may pick up additional configuration
/// parameters from the Flink configuration. For example, if the backend if configured in the application
/// without a default savepoint directory, it will pick up a default savepoint directory specified in the
/// Flink configuration of the running job/cluster. That behavior is implemented via the
/// <see cref="Configure"/> method.</para>
/// </summary>
[PublicEvolving]
public class FileSystemCheckpointStorage : IConfigurableCheckpointStorage
{
    /// <summary>Maximum size of state that is stored with the metadata, rather than in files (1
    /// MiByte).</summary>
    private const int MaxFileStateThreshold = FsCheckpointStreamFactory.MaxFileStateThreshold;

    /// <summary>The location where snapshots will be externalized.</summary>
    private readonly ExternalizedSnapshotLocation _location;

    private readonly int _fileStateThreshold;

    private readonly int _writeBufferSize;

    /// <summary>Switch to create checkpoint sub-directory with name of jobId. Null means not yet configured,
    /// in which case the default will be used.</summary>
    private readonly bool? _createCheckpointSubDirs;

    /// <summary>
    /// Creates a new checkpoint storage that stores its checkpoint data in the file system and location
    /// defined by the given URI.
    ///
    /// <para>A file system for the file system scheme in the URI (e.g., 'file://', 'hdfs://', or 'S3://')
    /// must be accessible via <see cref="Core.Fs.FileSystem.Get(Path)"/>.</para>
    ///
    /// <para>For a Job targeting HDFS, this means that the URI must either specify the authority (host and
    /// port), or that the Hadoop configuration that describes that information must be in the
    /// classpath.</para>
    /// </summary>
    /// <param name="checkpointDirectory">The path to write checkpoint metadata to.</param>
    public FileSystemCheckpointStorage(string checkpointDirectory)
        : this(new Path(checkpointDirectory))
    {
    }

    /// <inheritdoc cref="FileSystemCheckpointStorage(string)"/>
    public FileSystemCheckpointStorage(Path checkpointDirectory)
        : this(checkpointDirectory, -1, -1)
    {
    }

    /// <inheritdoc cref="FileSystemCheckpointStorage(Path, int, int)"/>
    public FileSystemCheckpointStorage(Path checkpointDirectory, int fileStateSizeThreshold)
        : this(checkpointDirectory, fileStateSizeThreshold, -1)
    {
    }

    /// <inheritdoc cref="FileSystemCheckpointStorage(string)"/>
    /// <param name="checkpointDirectory">The path to write checkpoint metadata to.</param>
    /// <param name="fileStateSizeThreshold">State below this size will be stored as part of the metadata,
    /// rather than in files. If -1, the value configured in the runtime configuration will be used, or the
    /// default value (20KB) if nothing is configured.</param>
    /// <param name="writeBufferSize">Write buffer size used to serialize state. If -1, the value configured
    /// in the runtime configuration will be used, or the default value (4KB) if nothing is
    /// configured.</param>
    public FileSystemCheckpointStorage(
        Path checkpointDirectory, int fileStateSizeThreshold, int writeBufferSize)
    {
        ArgumentNullException.ThrowIfNull(checkpointDirectory);
        if (fileStateSizeThreshold is < -1 or > MaxFileStateThreshold)
        {
            throw new ArgumentException(
                $"The threshold for file state size must be in [-1, {MaxFileStateThreshold}], where '-1' "
                    + "means to use the value from the deployment's configuration.");
        }
        if (writeBufferSize < -1)
        {
            throw new ArgumentException(
                "The write buffer size must be not less than '-1', where '-1' means to use the value from the"
                    + " deployment's configuration.");
        }

        _fileStateThreshold = fileStateSizeThreshold;
        _writeBufferSize = writeBufferSize;
        _location = new ExternalizedSnapshotLocation(checkpointDirectory);
    }

    /// <summary>Private constructor that creates a re-configured copy of the checkpoint storage.</summary>
    /// <param name="original">The checkpoint storage to re-configure</param>
    /// <param name="configuration">The configuration</param>
    private FileSystemCheckpointStorage(FileSystemCheckpointStorage original, IReadableConfig configuration)
    {
        _fileStateThreshold = original._fileStateThreshold >= 0
            ? original._fileStateThreshold
            : GetConfiguredFileStateThreshold(configuration);
        int bufferSize = original._writeBufferSize >= 0
            ? original._writeBufferSize
            : configuration.Get(CheckpointingOptions.FsWriteBufferSize);
        _writeBufferSize = Math.Max(bufferSize, _fileStateThreshold);
        _location = new ExternalizedSnapshotLocation(
            original.CheckpointPath, original.SavepointPath, configuration);
        _createCheckpointSubDirs =
            original._createCheckpointSubDirs ?? configuration.Get(
                CheckpointingOptions.CreateCheckpointSubDir);
    }

    private static int GetConfiguredFileStateThreshold(IReadableConfig configuration)
    {
        ConfigOption<MemorySize> option = CheckpointingOptions.FsSmallFileThreshold;
        long configuredStateThreshold = configuration.Get(option)!.Bytes;
        if (configuredStateThreshold is >= 0 and <= MaxFileStateThreshold)
        {
            return (int)configuredStateThreshold;
        }

        // because this is the only place we (unlikely) ever log, we lazily create the logger here
        FlinkLogging.CreateLogger(typeof(FileSystemCheckpointStorage)).LogWarning(
            "Ignoring invalid file size threshold value ({Option}): {Value} - using default value {Default} "
                + "instead.",
            option.Key,
            configuredStateThreshold,
            option.DefaultValue);
        return (int)option.DefaultValue!.Bytes;
    }

    /// <summary>The base directory where all the checkpoints are stored. The job-specific checkpoint
    /// directory is created inside this directory.</summary>
    public Path CheckpointPath => _location.BaseCheckpointPath!;

    /// <summary>The default location where savepoints will be externalized if set.</summary>
    public Path? SavepointPath => _location.BaseSavepointPath;

    /// <summary>
    /// The threshold below which state is stored as part of the metadata, rather than in files. This
    /// threshold ensures that the backend does not create a large amount of very small files, where
    /// potentially the file pointers are larger than the state itself.
    ///
    /// <para>If not explicitly configured, this is the default value of
    /// <see cref="CheckpointingOptions.FsSmallFileThreshold"/>.</para>
    /// </summary>
    public int MinFileSizeThreshold =>
        _fileStateThreshold >= 0
            ? _fileStateThreshold
            : (int)CheckpointingOptions.FsSmallFileThreshold.DefaultValue!.Bytes;

    /// <summary>
    /// The write buffer size for created checkpoint stream.
    ///
    /// <para>If not explicitly configured, this is the default value of
    /// <see cref="CheckpointingOptions.FsWriteBufferSize"/>.</para>
    /// </summary>
    public int WriteBufferSize =>
        _writeBufferSize >= 0 ? _writeBufferSize : CheckpointingOptions.FsWriteBufferSize.DefaultValue;

    /// <summary>Creates a copy of this checkpoint storage that uses the values defined in the configuration
    /// for fields where that were not specified in this checkpoint storage.</summary>
    /// <param name="config">the configuration</param>
    /// <returns>The re-configured variant of the checkpoint storage</returns>
    public FileSystemCheckpointStorage Configure(IReadableConfig config) => new(this, config);

    ICheckpointStorage IConfigurableCheckpointStorage.Configure(IReadableConfig config) => Configure(config);

    /// <summary>Creates a new <see cref="FileSystemCheckpointStorage"/> using the given
    /// configuration.</summary>
    /// <param name="config">The Flink configuration (loaded by the TaskManager).</param>
    /// <returns>The created checkpoint storage.</returns>
    /// <exception cref="IllegalConfigurationException">If the configuration misses critical values, or
    /// specifies invalid values</exception>
    public static FileSystemCheckpointStorage CreateFromConfig(IReadableConfig config)
    {
        // we need to explicitly read the checkpoint directory here, because that is a required constructor
        // parameter
        if (!config.TryGet(CheckpointingOptions.CheckpointsDirectory, out string? checkpointDir))
        {
            throw new IllegalConfigurationException(
                "Cannot create the file system state backend: The configuration does not specify the "
                    + $"checkpoint directory '{CheckpointingOptions.CheckpointsDirectory.Key}'");
        }

        try
        {
            return new FileSystemCheckpointStorage(checkpointDir).Configure(config);
        }
        catch (ArgumentException e)
        {
            throw new IllegalConfigurationException("Invalid configuration for the state backend", e);
        }
    }

    /// <inheritdoc/>
    public ICompletedCheckpointStorageLocation ResolveCheckpoint(string externalPointer) =>
        AbstractFsCheckpointStorageAccess.ResolveCheckpointPointer(externalPointer);

    /// <inheritdoc/>
    public ICheckpointStorageAccess CreateCheckpointStorage(JobID jobId)
    {
        ArgumentNullException.ThrowIfNull(jobId);
        return new FsCheckpointStorageAccess(
            CheckpointPath,
            SavepointPath,
            _createCheckpointSubDirs ?? CheckpointingOptions.CreateCheckpointSubDir.DefaultValue,
            jobId,
            MinFileSizeThreshold,
            WriteBufferSize);
    }

    public override bool Equals(object? obj) =>
        obj is FileSystemCheckpointStorage that
            && obj.GetType() == GetType()
            && _location.Equals(that._location)
            && _fileStateThreshold == that._fileStateThreshold
            && _writeBufferSize == that._writeBufferSize;

    public override int GetHashCode() => HashCode.Combine(_location, _fileStateThreshold, _writeBufferSize);
}
