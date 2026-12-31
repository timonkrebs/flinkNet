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

namespace FlinkNet.Runtime.State;

/// <summary>
/// A storage location for one particular checkpoint, offering data persistent, metadata persistence, and
/// lifecycle/cleanup methods.
///
/// <para>Storage locations are typically created and initialized via
/// <see cref="ICheckpointStorageCoordinatorView.InitializeLocationForCheckpoint"/> or
/// <see cref="ICheckpointStorageCoordinatorView.InitializeLocationForSavepoint"/>.</para>
/// </summary>
public interface ICheckpointStorageLocation : ICheckpointStreamFactory
{
    /// <summary>Creates the output stream to persist the checkpoint metadata to.</summary>
    /// <returns>The output stream to persist the checkpoint metadata to.</returns>
    /// <exception cref="IOException">Thrown, if the stream cannot be opened due to an I/O error.</exception>
    CheckpointMetadataOutputStream CreateMetadataOutputStream();

    /// <summary>Disposes the checkpoint location in case the checkpoint has failed. This method disposes all
    /// the data at that location, not just the data written by the particular node or process that calls this
    /// method.</summary>
    void DisposeOnFailure();

    /// <summary>
    /// A reference to the storage location. This reference is sent to the target storage location via
    /// checkpoint RPC messages and checkpoint barriers, in a format avoiding backend-specific classes.
    ///
    /// <para>If there is no custom location information that needs to be communicated, this can simply be
    /// <see cref="CheckpointStorageLocationReference.Default"/>.</para>
    /// </summary>
    CheckpointStorageLocationReference LocationReference { get; }
}

/// <summary>Describes the storage aspect of a completed checkpoint. It can be used to obtain access to the
/// metadata, get a reference pointer to the checkpoint, or to dispose the storage location.</summary>
public interface ICompletedCheckpointStorageLocation
{
    /// <summary>The external pointer to the checkpoint. The pointer can be used to resume a program from the
    /// savepoint or checkpoint, and is typically passed as a command line argument, an HTTP request
    /// parameter, or stored in a system like ZooKeeper.</summary>
    string ExternalPointer { get; }

    /// <summary>The state handle to the checkpoint's metadata.</summary>
    IStreamStateHandle MetadataHandle { get; }

    /// <summary>Disposes the storage location. This method should be called after all state objects have been
    /// released. It typically disposes the base structure of the checkpoint storage, like the checkpoint
    /// directory.</summary>
    void DisposeStorageLocation();
}
