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
using FlinkNet.Runtime.Io.Network.Buffers;

namespace FlinkNet.Tests.Runtime.Io.Network.Buffers;

/// <summary>Implementation of <see cref="IBufferPool"/> that works on un-pooled memory segments.</summary>
public class UnpooledBufferPool : NoOpBufferPool
{
    private const int SegmentSize = 1024;

    public override bool IsDestroyed => false;

    public override int NumberOfRequiredMemorySegments => int.MaxValue;

    public override int MaxNumberOfMemorySegments => -1;

    public override int NumBuffers => int.MaxValue;

    public override int NumberOfAvailableMemorySegments => int.MaxValue;

    public override IBuffer RequestBuffer() => new NetworkBuffer(RequestMemorySegment(), this);

    public override BufferBuilder RequestBufferBuilder() => new(RequestMemorySegment(), this);

    public override BufferBuilder RequestBufferBuilder(int targetChannel) => RequestBufferBuilder();

    public override BufferBuilder RequestBufferBuilderBlocking() => RequestBufferBuilder();

    public override BufferBuilder RequestBufferBuilderBlocking(int targetChannel) => RequestBufferBuilder();

    public override MemorySegment RequestMemorySegment() =>
        MemorySegmentFactory.AllocateUnpooledSegment(SegmentSize);

    public override MemorySegment RequestMemorySegmentBlocking() => RequestMemorySegment();

    public override int BestEffortGetNumOfUsedBuffers() => 0;

    public override void Recycle(MemorySegment memorySegment) => memorySegment.Free();
}
