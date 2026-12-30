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

using FlinkNet.Runtime.State.Storage;

namespace FlinkNet.Runtime.State.Memory;

/// <summary><see cref="ICheckpointStreamFactory"/> that produces streams that write to in-memory byte
/// arrays.</summary>
/// <param name="maxStateSize">The maximal size of the serialized state</param>
public class MemCheckpointStreamFactory(int maxStateSize) : ICheckpointStreamFactory
{
    /// <inheritdoc/>
    public CheckpointStateOutputStream CreateCheckpointStateOutputStream(CheckpointedStateScope scope) =>
        new MemoryCheckpointOutputStream(maxStateSize);

    public override string ToString() => "In-Memory Stream Factory";

    private static void CheckSize(long size, int maxSize)
    {
        if (size > maxSize)
        {
            throw new IOException(
                $"Size of the state is larger than the maximum permitted memory-backed state. Size={size},"
                    + $" maxSize={maxSize}. Consider using a different checkpoint storage, like the"
                    + $" {nameof(FileSystemCheckpointStorage)}.");
        }
    }

    /// <summary>
    /// A <see cref="CheckpointStateOutputStream"/> that writes into a byte array.
    ///
    /// <para>PORT NOTE: if another thread closes the stream, the thread that writes to it stops with the next
    /// write. In Java, it only fails at the end.</para>
    /// </summary>
    public class MemoryCheckpointOutputStream(int maxSize) : CheckpointStateOutputStream
    {
        private readonly MemoryStream _os = new();

        private bool _isEmpty = true;

        /// <summary>1 if the stream is closed</summary>
        private int _closed;

        public bool IsClosed => Volatile.Read(ref _closed) != 0;

        /// <inheritdoc/>
        public override void WriteByte(byte value)
        {
            CheckNotClosed();
            _os.WriteByte(value);
            _isEmpty = false;
        }

        /// <inheritdoc/>
        public override void Write(ReadOnlySpan<byte> buffer)
        {
            CheckNotClosed();
            _os.Write(buffer);
            _isEmpty = false;
        }

        /// <inheritdoc/>
        public override void Flush()
        {
        }

        /// <inheritdoc/>
        public override void Sync()
        {
        }

        /// <inheritdoc/>
        public override long GetPos() => _os.Position;

        /// <inheritdoc/>
        public override IStreamStateHandle? CloseAndGetHandle() =>
            _isEmpty ? null : new ByteStreamStateHandle(Guid.NewGuid().ToString(), CloseAndGetBytes());

        /// <summary>Closes the stream and returns the byte array containing the stream's data.</summary>
        /// <returns>The byte array containing the stream's data.</returns>
        /// <exception cref="IOException">Thrown if the size of the data exceeds the maximal</exception>
        public byte[] CloseAndGetBytes()
        {
            if (Interlocked.Exchange(ref _closed, 1) != 0)
            {
                throw new IOException("stream has already been closed");
            }
            CheckSize(_os.Length, maxSize);
            return _os.ToArray();
        }

        /// <inheritdoc/>
        protected override void Dispose(bool disposing)
        {
            Volatile.Write(ref _closed, 1);
            base.Dispose(disposing);
        }

        private void CheckNotClosed()
        {
            if (IsClosed)
            {
                throw new IOException("stream has already been closed");
            }
        }
    }
}
