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

/// <summary>Creates streams into the memory that tell how they were closed.</summary>
internal sealed class RecordingStreamFactory : ICheckpointStreamFactory
{
    /// <summary>All streams that this factory has created.</summary>
    public List<RecordingStream> Streams { get; } = [];

    public CheckpointStateOutputStream CreateCheckpointStateOutputStream(CheckpointedStateScope scope)
    {
        var stream = new RecordingStream(scope);
        Streams.Add(stream);
        return stream;
    }

    internal sealed class RecordingStream(CheckpointedStateScope scope)
        : MemCheckpointStreamFactory.MemoryCheckpointOutputStream(1024 * 1024)
    {
        public CheckpointedStateScope Scope => scope;

        /// <summary>Whether the state was completed.</summary>
        public bool IsCompleted { get; private set; }

        /// <summary>Whether the stream was closed before the state was complete. A file would be deleted
        /// then.</summary>
        public bool IsDiscarded { get; private set; }

        public bool IsDisposed { get; private set; }

        public int NumFlushes { get; private set; }

        /// <summary>Called while the state is being completed.</summary>
        public Action? WhileCompleting { get; set; }

        public Exception? FailureWhileClosing { get; set; }

        public override void Flush()
        {
            NumFlushes++;
            base.Flush();
        }

        public override IStreamStateHandle? CloseAndGetHandle()
        {
            IsCompleted = true;
            WhileCompleting?.Invoke();
            return base.CloseAndGetHandle();
        }

        protected override void Dispose(bool disposing)
        {
            IsDiscarded = !IsCompleted;
            IsDisposed = true;
            base.Dispose(disposing);
            if (FailureWhileClosing is not null)
            {
                throw FailureWhileClosing;
            }
        }
    }
}
