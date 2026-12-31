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
/// An output stream for checkpoint metadata.
///
/// <para>This stream is similar to the <see cref="CheckpointStateOutputStream"/>, but for metadata files
/// rather than data files.</para>
///
/// <para>This stream always creates a file, regardless of the amount of data written.</para>
///
/// <para><see cref="Stream.Dispose()"/> should close the stream, if has not been closed before. If this
/// method actually closes the stream, it should delete/release the resource behind the stream, such as the
/// file that the stream writes to. This implies that it is intended to be the "unsuccessful close", such as
/// when cancelling the stream writing, or when an exception occurs. Closing the stream for the successful
/// case must go through <see cref="CloseAndFinalizeCheckpoint"/>.</para>
/// </summary>
public abstract class CheckpointMetadataOutputStream : WriteOnlyStream
{
    /// <summary>Closes the stream after all metadata was written and finalizes the checkpoint
    /// location.</summary>
    /// <returns>An object representing a finalized checkpoint storage location.</returns>
    /// <exception cref="IOException">Thrown, if the stream cannot be closed or the finalization
    /// fails.</exception>
    public abstract ICompletedCheckpointStorageLocation CloseAndFinalizeCheckpoint();
}
