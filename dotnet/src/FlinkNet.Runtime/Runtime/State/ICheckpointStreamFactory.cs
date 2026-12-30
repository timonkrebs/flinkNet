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
/// A factory for checkpoint output streams, which are used to persist data for checkpoints.
///
/// <para>Stream factories can be created from the <see cref="ICheckpointStorageAccess"/> through
/// <see cref="ICheckpointStorageWorkerView.ResolveCheckpointStorageLocation"/>.</para>
///
/// <para>PORT NOTE: the methods of Java that duplicate or reuse the files of an earlier checkpoint are
/// missing. Only incremental checkpoints and the merging of files need them.</para>
/// </summary>
public interface ICheckpointStreamFactory
{
    /// <summary>Creates an new <see cref="CheckpointStateOutputStream"/>. When the stream is closed, it
    /// returns a state handle that can retrieve the state back.</summary>
    /// <param name="scope">The state's scope, whether it is exclusive or shared.</param>
    /// <returns>An output stream that writes state for the given checkpoint.</returns>
    /// <exception cref="IOException">Exceptions may occur while creating the stream and should be
    /// forwarded.</exception>
    CheckpointStateOutputStream CreateCheckpointStateOutputStream(CheckpointedStateScope scope);
}
