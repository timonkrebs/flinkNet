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

namespace FlinkNet.Runtime.State;

/// <summary>Implementations of this interface should implement methods acting as an administration role for
/// checkpoint storage, which defined in <see cref="ICheckpointStorageCoordinatorView"/>. And also implement
/// methods acting as a worker role, which defined in <see cref="ICheckpointStorageWorkerView"/>.</summary>
public interface ICheckpointStorageAccess : ICheckpointStorageCoordinatorView, ICheckpointStorageWorkerView;

/// <summary>
/// This interface creates a <see cref="ICheckpointStorageLocation"/> to which an individual checkpoint or
/// savepoint is stored.
///
/// <para>Methods of this interface act as an administration role in checkpoint coordinator.</para>
/// </summary>
public interface ICheckpointStorageCoordinatorView
{
    /// <summary>
    /// Whether this backend supports highly available storage of data.
    ///
    /// <para>Some state backends may not support highly-available durable storage, with default settings,
    /// which makes them suitable for zero-config prototyping, but not for actual production setups.</para>
    /// </summary>
    bool SupportsHighlyAvailableStorage { get; }

    /// <summary>Whether the storage has a default savepoint location configured.</summary>
    bool HasDefaultSavepointLocation { get; }

    /// <summary>
    /// Resolves the given pointer to a checkpoint/savepoint into a checkpoint location. The location supports
    /// reading the checkpoint metadata, or disposing the checkpoint storage location.
    ///
    /// <para>If the state backend cannot understand the format of the pointer (for example because it was
    /// created by a different state backend) this method should throw an <see cref="IOException"/>.</para>
    /// </summary>
    /// <param name="externalPointer">The external checkpoint pointer to resolve.</param>
    /// <returns>The checkpoint location handle.</returns>
    /// <exception cref="IOException">Thrown, if the state backend does not understand the pointer, or if the
    /// pointer could not be resolved due to an I/O error.</exception>
    ICompletedCheckpointStorageLocation ResolveCheckpoint(string externalPointer);

    /// <summary>
    /// Initializes the necessary prerequisites for storage locations of checkpoints.
    ///
    /// <para>For file-based checkpoint storage, this method would initialize essential base checkpoint
    /// directories on checkpoint coordinator side and should be executed before calling
    /// <see cref="InitializeLocationForCheckpoint"/>.</para>
    /// </summary>
    /// <exception cref="IOException">Thrown, if these base storage locations cannot be initialized due to an
    /// I/O exception.</exception>
    void InitializeBaseLocationsForCheckpoint();

    /// <summary>
    /// Initializes a storage location for new checkpoint with the given ID.
    ///
    /// <para>The returned storage location can be used to write the checkpoint data and metadata to and to
    /// obtain the pointers for the location(s) where the actual checkpoint data should be stored.</para>
    /// </summary>
    /// <param name="checkpointId">The ID (logical timestamp) of the checkpoint that should be
    /// persisted.</param>
    /// <returns>A storage location for the data and metadata of the given checkpoint.</returns>
    /// <exception cref="IOException">Thrown if the storage location cannot be initialized due to an I/O
    /// exception.</exception>
    ICheckpointStorageLocation InitializeLocationForCheckpoint(long checkpointId);

    /// <summary>
    /// Initializes a storage location for new savepoint with the given ID.
    ///
    /// <para>If an external location pointer is passed, the savepoint storage location will be initialized at
    /// the location of that pointer. If the external location pointer is null, the default savepoint location
    /// will be used. If no default savepoint location is configured, this will throw an exception. Whether a
    /// default savepoint location is configured can be checked via
    /// <see cref="HasDefaultSavepointLocation"/>.</para>
    /// </summary>
    /// <param name="checkpointId">The ID (logical timestamp) of the savepoint's checkpoint.</param>
    /// <param name="externalLocationPointer">Optionally, a pointer to the location where the savepoint should
    /// be stored. May be null.</param>
    /// <returns>A storage location for the data and metadata of the savepoint.</returns>
    /// <exception cref="IOException">Thrown if the storage location cannot be initialized due to an I/O
    /// exception.</exception>
    ICheckpointStorageLocation InitializeLocationForSavepoint(
        long checkpointId, string? externalLocationPointer);
}

/// <summary>
/// This interface implements the durable storage of checkpoint data and metadata streams. An individual
/// checkpoint or savepoint is stored to a <see cref="ICheckpointStorageLocation"/> which created by
/// <see cref="ICheckpointStorageCoordinatorView"/>.
///
/// <para>Methods of this interface act as a worker role in task manager.</para>
///
/// <para>PORT NOTE: Java's methods to copy files for incremental checkpoints and to merge files are
/// missing.</para>
/// </summary>
[Internal]
public interface ICheckpointStorageWorkerView
{
    /// <summary>
    /// Resolves a storage location reference into a <see cref="ICheckpointStreamFactory"/>.
    ///
    /// <para>The reference may be the
    /// <see cref="CheckpointStorageLocationReference.IsDefaultReference">default reference</see>, in which
    /// case the method should return the default location, taking existing configuration and checkpoint ID
    /// into account.</para>
    /// </summary>
    /// <param name="checkpointId">The ID of the checkpoint that the location is initialized for.</param>
    /// <param name="reference">The checkpoint location reference.</param>
    /// <returns>A checkpoint storage location reflecting the reference and checkpoint ID.</returns>
    /// <exception cref="IOException">Thrown, if the storage location cannot be initialized from the
    /// reference.</exception>
    ICheckpointStreamFactory ResolveCheckpointStorageLocation(
        long checkpointId, CheckpointStorageLocationReference reference);

    /// <summary>
    /// Opens a stream to persist checkpoint state data that is owned strictly by tasks and not attached to
    /// the life cycle of a specific checkpoint.
    ///
    /// <para>This method should be used when the persisted data cannot be immediately dropped once the
    /// checkpoint that created it is dropped. Examples are write-ahead-logs. For those, the state can only be
    /// dropped once the data has been moved to the target system, which may sometimes take longer than one
    /// checkpoint (if the target system is temporarily unable to keep up).</para>
    ///
    /// <para>The fact that the job manager does not own the life cycle of this type of state means also that
    /// it is strictly the responsibility of the tasks to handle the cleanup of this data.</para>
    /// </summary>
    /// <returns>A checkpoint state stream to the location for state owned by tasks.</returns>
    /// <exception cref="IOException">Thrown, if the stream cannot be opened.</exception>
    CheckpointStateOutputStream CreateTaskOwnedStateStream();
}
