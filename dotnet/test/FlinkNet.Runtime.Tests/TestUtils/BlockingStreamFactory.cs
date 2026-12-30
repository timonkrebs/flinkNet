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

using FlinkNet.Runtime.State;
using FlinkNet.Runtime.State.Memory;

namespace FlinkNet.Tests.TestUtils;

/// <summary><see cref="ICheckpointStreamFactory"/> for tests that allows for testing cancellation in async
/// IO. Port of Java's <c>BlockerCheckpointStreamFactory</c>.</summary>
/// <param name="blockAtPosition">The position of a stream at which it waits.</param>
public sealed class BlockingStreamFactory(int blockAtPosition = 0) : ICheckpointStreamFactory
{
    /// <summary>Set as soon as a stream has reached the position, or is closed.</summary>
    public ManualResetEventSlim? Reached { get; set; }

    /// <summary>A stream that has reached the position waits for this event.</summary>
    public ManualResetEventSlim? Continue { get; set; }

    /// <summary>All streams that this factory has created.</summary>
    public List<BlockingStream> CreatedStreams { get; } = [];

    public CheckpointStateOutputStream CreateCheckpointStateOutputStream(CheckpointedStateScope scope)
    {
        var stream = new BlockingStream(blockAtPosition, Reached, Continue);
        lock (CreatedStreams)
        {
            CreatedStreams.Add(stream);
        }

        return stream;
    }

    /// <summary>A stream into the memory that waits at a position.</summary>
    public sealed class BlockingStream(
        int blockAtPosition, ManualResetEventSlim? reached, ManualResetEventSlim? continueWriting)
        : CheckpointStateOutputStream
    {
        private readonly MemCheckpointStreamFactory.MemoryCheckpointOutputStream _stream = new(1024 * 1024);

        public bool IsClosed => _stream.IsClosed;

        public override long GetPos() => _stream.GetPos();

        public override void Write(ReadOnlySpan<byte> buffer)
        {
            int bytesBefore = blockAtPosition - (int)_stream.GetPos();
            if (bytesBefore >= 0 && bytesBefore < buffer.Length)
            {
                _stream.Write(buffer[..bytesBefore]);
                buffer = buffer[bytesBefore..];
                reached?.Set();
                continueWriting?.Wait();
            }

            _stream.Write(buffer);
        }

        public override void WriteByte(byte value) => Write([value]);

        public override void Flush()
        {
        }

        public override void Sync()
        {
        }

        public override IStreamStateHandle? CloseAndGetHandle() => _stream.CloseAndGetHandle();

        protected override void Dispose(bool disposing)
        {
            if (disposing)
            {
                _stream.Dispose();
                reached?.Set();
                continueWriting?.Set();
            }

            base.Dispose(disposing);
        }
    }
}
