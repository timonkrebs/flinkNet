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
using FlinkNet.Runtime.State.Memory;
using Path = FlinkNet.Core.Fs.Path;

namespace FlinkNet.Runtime.State.Storage;

/// <summary>
/// The <see cref="ICheckpointStorage"/> checkpoints state directly to the JobManager's memory (hence the
/// name), but savepoints will be persisted to a file system.
///
/// <para>This checkpoint storage is primarily for experimentation, quick local setups, or for streaming
/// applications that have very small state: Because it requires checkpoints to go through the JobManager's
/// memory, larger state will occupy larger portions of the JobManager's main memory, reducing operational
/// stability. For any other setup, the <see cref="FileSystemCheckpointStorage"/> should be used. The
/// <see cref="FileSystemCheckpointStorage"/> but checkpoints state directly to files rather than to the
/// JobManager's memory, thus supporting larger state sizes and more highly available recovery.</para>
///
/// <para><b>State Size Considerations.</b> State checkpointing with this storage is subject to the following
/// conditions:</para>
///
/// <list type="bullet">
///   <item><description>Each individual state must not exceed the configured maximum state size (see
///   <see cref="MaxStateSize"/>.</description></item>
///   <item><description>All state from one task (i.e., the sum of all operator states and keyed states from
/// all chained   operators of the task) must not exceed what the RPC system supports, which is be default
/// &lt; 10 MB. That limit can be   configured up, but that is typically not advised.</description></item>
///   <item><description>The sum of all states in the application times all retained checkpoints must
/// comfortably fit into the   JobManager's heap space.</description></item>
/// </list>
///
/// <para><b>Persistence Guarantees.</b> For the use cases where the state sizes can be handled by this
/// checkpoint storage, the storage does guarantee persistence for savepoints, externalized checkpoints (if
/// configured), and checkpoints (when high-availability is configured).</para>
///
/// <para><b>Configuration.</b> As for all checkpoint storage, this storage policy can either be configured
/// within the application (by creating the storage with the respective constructor parameters and setting it
/// on the execution environment) or by specifying it in the Flink configuration.</para>
///
/// <para>If the checkpoint storage was specified in the application, it may pick up additional configuration
/// parameters from the Flink configuration. For example, if the storage if configured in the application
/// without a default savepoint directory, it will pick up a default savepoint directory specified in the
/// Flink configuration of the running job/cluster. That behavior is implemented via the
/// <see cref="Configure"/> method.</para>
/// </summary>
[PublicEvolving]
public class JobManagerCheckpointStorage : IConfigurableCheckpointStorage
{
    /// <summary>The default maximal size that the snapshotted memory state may have (5 MiBytes).</summary>
    public const int DefaultMaxStateSize = 5 * 1024 * 1024;

    /// <summary>The optional locations where snapshots will be externalized.</summary>
    private readonly ExternalizedSnapshotLocation _location;

    /// <summary>Switch to create checkpoint sub-directory with name of jobId. Null means not yet configured,
    /// in which case the default will be used.</summary>
    private readonly bool? _createCheckpointSubDirs;

    /// <summary>
    /// Creates a new job manager checkpoint storage that accepts states whose serialized forms are up to the
    /// default state size (5 MB).
    ///
    /// <para>Checkpoint and default savepoint locations are used as specified in the runtime
    /// configuration.</para>
    /// </summary>
    public JobManagerCheckpointStorage()
        : this(null, DefaultMaxStateSize)
    {
    }

    /// <summary>
    /// Creates a new storage with a maximal state size.
    ///
    /// <para><b>WARNING:</b> Increasing the size of this value beyond the default value
    /// (<see cref="DefaultMaxStateSize"/>) should be done with care. The checkpointed state needs to be send
    /// to the JobManager via limited size RPC messages, and there and the JobManager needs to be able to hold
    /// all aggregated state in its memory.</para>
    /// </summary>
    /// <param name="maxStateSize">The maximal size of the serialized state.</param>
    public JobManagerCheckpointStorage(int maxStateSize)
        : this(null, maxStateSize)
    {
    }

    /// <summary>Creates a new storage with a path to persist checkpoint metadata to.</summary>
    /// <param name="checkpointPath">path to write checkpoint metadata to.</param>
    public JobManagerCheckpointStorage(string checkpointPath)
        : this(new Path(checkpointPath), DefaultMaxStateSize)
    {
    }

    /// <summary>
    /// Creates a new storage, setting optionally the path to persist checkpoint metadata to, as well as the
    /// maximal state size.
    ///
    /// <para><b>WARNING:</b> Increasing the size of this value beyond the default value
    /// (<see cref="DefaultMaxStateSize"/>) should be done with care. The checkpointed state needs to be send
    /// to the JobManager via limited size RPC messages, and there and the JobManager needs to be able to hold
    /// all aggregated state in its memory.</para>
    /// </summary>
    /// <param name="checkpointPath">path to write checkpoint metadata to. If null, the value from the runtime
    /// configuration will be used.</param>
    /// <param name="maxStateSize">The maximal size of the serialized state.</param>
    public JobManagerCheckpointStorage(Path? checkpointPath, int maxStateSize)
    {
        if (maxStateSize <= 0)
        {
            throw new ArgumentException("maxStateSize must be > 0");
        }
        MaxStateSize = maxStateSize;
        _location = new ExternalizedSnapshotLocation(checkpointPath);
    }

    /// <summary>Private constructor that creates a re-configured copy of the checkpoint storage.</summary>
    private JobManagerCheckpointStorage(JobManagerCheckpointStorage original, IReadableConfig config)
    {
        MaxStateSize = original.MaxStateSize;
        _location = new ExternalizedSnapshotLocation(original.CheckpointPath, original.SavepointPath, config);
        _createCheckpointSubDirs =
            original._createCheckpointSubDirs ?? config.Get(CheckpointingOptions.CreateCheckpointSubDir);
    }

    /// <summary>The maximum size that an individual state can have, as configured in the constructor (by
    /// default <see cref="DefaultMaxStateSize"/>).</summary>
    public int MaxStateSize { get; }

    /// <summary>The location where checkpoints will be externalized if set.</summary>
    public Path? CheckpointPath => _location.BaseCheckpointPath;

    /// <summary>The default location where savepoints will be externalized if set.</summary>
    public Path? SavepointPath => _location.BaseSavepointPath;

    /// <summary>Creates a copy of this checkpoint storage that uses the values defined in the configuration
    /// for fields where that were not specified in this checkpoint storage.</summary>
    /// <param name="config">The configuration</param>
    /// <returns>The re-configured variant of the checkpoint storage</returns>
    public JobManagerCheckpointStorage Configure(IReadableConfig config) => new(this, config);

    ICheckpointStorage IConfigurableCheckpointStorage.Configure(IReadableConfig config) => Configure(config);

    /// <summary>Creates a new <see cref="JobManagerCheckpointStorage"/> using the given
    /// configuration.</summary>
    /// <param name="config">The Flink configuration (loaded by the TaskManager).</param>
    /// <returns>The created checkpoint storage.</returns>
    /// <exception cref="IllegalConfigurationException">If the configuration misses critical values, or
    /// specifies invalid values</exception>
    public static JobManagerCheckpointStorage CreateFromConfig(IReadableConfig config)
    {
        try
        {
            return new JobManagerCheckpointStorage().Configure(config);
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
    public ICheckpointStorageAccess CreateCheckpointStorage(JobID jobId) =>
        new MemoryBackendCheckpointStorageAccess(
            jobId,
            CheckpointPath,
            SavepointPath,
            _createCheckpointSubDirs ?? CheckpointingOptions.CreateCheckpointSubDir.DefaultValue,
            MaxStateSize);

    public override string ToString() =>
        $"JobManagerCheckpointStorage (checkpoints to JobManager) ( maxStateSize: {MaxStateSize})";
}
