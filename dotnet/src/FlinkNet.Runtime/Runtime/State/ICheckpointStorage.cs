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

namespace FlinkNet.Runtime.State;

/// <summary>
/// Defines how <see cref="IStateBackend"/>s store their state for fault tolerance in streaming applications.
/// Various implementations store their checkpoints in different fashions and have different requirements and
/// availability guarantees.
///
/// <para>For example, <see cref="Storage.JobManagerCheckpointStorage"/> stores checkpoints in the memory of
/// the JobManager. It is lightweight and without additional dependencies but is not scalable and only
/// supports small state sizes. This checkpoint storage policy is convenient for local testing and
/// development.</para>
///
/// <para><see cref="Storage.FileSystemCheckpointStorage"/> stores checkpoints in a filesystem. For systems
/// like HDFS, NFS Drives, S3, and GCS, this storage policy supports large state size, in the magnitude of
/// many terabytes while providing a highly available foundation for stateful applications. This checkpoint
/// storage policy is recommended for most production deployments.</para>
///
/// <para><b>Raw Bytes Storage.</b> The checkpoint storage creates services for <i>raw bytes storage</i>. The
/// <i>raw bytes storage</i> (through the <see cref="ICheckpointStreamFactory"/>) is the fundamental service
/// that simply stores bytes in a fault tolerant fashion. This service is used by the JobManager to store
/// checkpoint and recovery metadata and is typically also used by the keyed- and operator state backends to
/// store checkpointed state.</para>
///
/// <para><b>Serializability.</b> Implementations need to be serializable, because they distributed across
/// parallel processes (for distributed execution) together with the streaming application code. Because of
/// that, implementations are meant to be like <i>factories</i> that create the proper state stores that
/// provide access to the persistent layer. That way, the storage policy can be very lightweight (contain only
/// configurations) which makes it easier to be serializable.</para>
///
/// <para><b>Thread Safety.</b> Checkpoint storage implementations have to be thread-safe. Multiple threads
/// may be creating streams concurrently.</para>
/// </summary>
[PublicEvolving]
public interface ICheckpointStorage
{
    /// <summary>Resolves the given pointer to a checkpoint/savepoint into a checkpoint location. The location
    /// supports reading the checkpoint metadata, or disposing the checkpoint storage location.</summary>
    /// <param name="externalPointer">The external checkpoint pointer to resolve.</param>
    /// <returns>The checkpoint location handle.</returns>
    /// <exception cref="IOException">Thrown, if the state backend does not understand the pointer, or if the
    /// pointer could not be resolved due to an I/O error.</exception>
    ICompletedCheckpointStorageLocation ResolveCheckpoint(string externalPointer);

    /// <summary>Creates a storage for checkpoints for the given job. The checkpoint storage is used to write
    /// checkpoint data and metadata.</summary>
    /// <param name="jobId">The job to store checkpoint data for.</param>
    /// <returns>A checkpoint storage for the given job.</returns>
    /// <exception cref="IOException">Thrown if the checkpoint storage cannot be initialized.</exception>
    ICheckpointStorageAccess CreateCheckpointStorage(JobID jobId);
}

/// <summary>
/// A factory to create a specific <see cref="ICheckpointStorage"/>. The storage creation gets a configuration
/// object that can be used to read further config values.
///
/// <para>The checkpoint storage factory is typically specified in the configuration to produce a configured
/// storage backend.</para>
/// </summary>
/// <typeparam name="T">The type of the checkpoint storage created.</typeparam>
[PublicEvolving]
public interface ICheckpointStorageFactory<out T>
    where T : class, ICheckpointStorage
{
    /// <summary>Creates the checkpoint storage, optionally using the given configuration.</summary>
    /// <param name="config">The Flink configuration (loaded by the TaskManager).</param>
    /// <returns>The created checkpoint storage.</returns>
    /// <exception cref="IllegalConfigurationException">If the configuration misses critical values, or
    /// specifies invalid values</exception>
    T CreateFromConfig(IReadableConfig config);
}

/// <summary>An interface for checkpoint storage types that pick up additional parameters from a
/// configuration.</summary>
[Internal]
public interface IConfigurableCheckpointStorage : ICheckpointStorage
{
    /// <summary>
    /// Creates a variant of the checkpoint storage that applies additional configuration parameters.
    ///
    /// <para>Settings that were directly done on the original checkpoint storage object in the application
    /// program typically have precedence over setting picked up from the configuration.</para>
    ///
    /// <para>If no configuration is applied, or if the method directly applies configuration values to the
    /// (mutable) checkpoint storage object, this method may return the original checkpoint storage object.
    /// Otherwise it typically returns a modified copy.</para>
    /// </summary>
    /// <param name="config">The configuration to pick the values from.</param>
    /// <returns>A reconfigured checkpoint storage.</returns>
    /// <exception cref="IllegalConfigurationException">Thrown if the configuration contained invalid
    /// entries.</exception>
    ICheckpointStorage Configure(IReadableConfig config);
}
