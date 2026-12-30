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

using FlinkNet.Core.Memory;
using FlinkNet.Runtime.Io;
using FlinkNet.Runtime.Io.Network.Buffers;

namespace FlinkNet.Tests.Runtime.Io.Network.Buffers;

/// <summary>No-op implementation of <see cref="IBufferPool"/>.</summary>
public class NoOpBufferPool : IBufferPool
{
    public virtual bool IsDestroyed => throw new NotSupportedException();

    public virtual int NumberOfRequiredMemorySegments => throw new NotSupportedException();

    public virtual int MaxNumberOfMemorySegments => throw new NotSupportedException();

    public virtual int NumBuffers => throw new NotSupportedException();

    public virtual int MaxOverdraftBuffersPerGate
    {
        get => throw new NotSupportedException();
        set => throw new NotSupportedException();
    }

    public virtual int NumberOfAvailableMemorySegments => throw new NotSupportedException();

    public virtual void ReserveSegments(int numberOfSegmentsToReserve)
    {
    }

    public virtual void LazyDestroy()
    {
    }

    public virtual IBuffer? RequestBuffer() => throw new NotSupportedException();

    public virtual BufferBuilder? RequestBufferBuilder() => throw new NotSupportedException();

    public virtual BufferBuilder? RequestBufferBuilder(int targetChannel) =>
        throw new NotSupportedException();

    public virtual BufferBuilder RequestBufferBuilderBlocking() => throw new NotSupportedException();

    public virtual BufferBuilder RequestBufferBuilderBlocking(int targetChannel) =>
        throw new NotSupportedException();

    public virtual MemorySegment? RequestMemorySegment() => throw new NotSupportedException();

    public virtual MemorySegment RequestMemorySegmentBlocking() => throw new NotSupportedException();

    public virtual bool AddBufferListener(IBufferListener listener) => throw new NotSupportedException();

    public virtual void SetNumBuffers(int numBuffers) => throw new NotSupportedException();

    public virtual int BestEffortGetNumOfUsedBuffers() => throw new NotSupportedException();

    public virtual void Recycle(MemorySegment memorySegment) => throw new NotSupportedException();

    public virtual Task GetAvailableFuture() => IAvailabilityProvider.Available;
}
