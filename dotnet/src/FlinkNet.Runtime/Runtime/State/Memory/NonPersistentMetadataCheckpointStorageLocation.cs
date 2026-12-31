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

namespace FlinkNet.Runtime.State.Memory;

/// <summary>A checkpoint storage location for the <see cref="MemCheckpointStreamFactory"/> in case no durable
/// persistence for metadata has been configured.</summary>
/// <param name="maxStateSize">The maximal size of the serialized state</param>
public class NonPersistentMetadataCheckpointStorageLocation(int maxStateSize)
    : MemCheckpointStreamFactory(maxStateSize), ICheckpointStorageLocation
{
    /// <summary>The external pointer returned for checkpoints that are not externally addressable.</summary>
    public const string ExternalPointer = "<checkpoint-not-externally-addressable>";

    /// <inheritdoc/>
    public CheckpointMetadataOutputStream CreateMetadataOutputStream() => new MetadataOutputStream();

    /// <inheritdoc/>
    public void DisposeOnFailure()
    {
    }

    /// <inheritdoc/>
    public CheckpointStorageLocationReference LocationReference => CheckpointStorageLocationReference.Default;

    /// <summary>A <see cref="ICompletedCheckpointStorageLocation"/> that is not persistent and only holds the
    /// metadata in an internal byte array.</summary>
    private sealed class NonPersistentCompletedCheckpointStorageLocation(ByteStreamStateHandle metaDataHandle)
        : ICompletedCheckpointStorageLocation
    {
        public string ExternalPointer => NonPersistentMetadataCheckpointStorageLocation.ExternalPointer;

        public IStreamStateHandle MetadataHandle => metaDataHandle;

        public void DisposeStorageLocation()
        {
        }
    }

    private sealed class MetadataOutputStream : CheckpointMetadataOutputStream
    {
        private readonly MemoryStream _os = new();

        /// <summary>1 if the stream is closed</summary>
        private int _closed;

        public override void WriteByte(byte value) => _os.WriteByte(value);

        public override void Write(ReadOnlySpan<byte> buffer) => _os.Write(buffer);

        public override void Flush()
        {
        }

        public override long GetPos() => _os.Position;

        public override void Sync()
        {
        }

        public override ICompletedCheckpointStorageLocation CloseAndFinalizeCheckpoint() =>
            Interlocked.Exchange(ref _closed, 1) == 0
                ? new NonPersistentCompletedCheckpointStorageLocation(
                    new ByteStreamStateHandle(Guid.NewGuid().ToString(), _os.ToArray()))
                : throw new IOException("Already closed");

        protected override void Dispose(bool disposing)
        {
            Volatile.Write(ref _closed, 1);
            base.Dispose(disposing);
        }
    }
}
