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
using Xunit;

namespace FlinkNet.Tests.Core.Memory;

/// <summary>Tests for the <see cref="MemorySegment"/> in on-heap mode.</summary>
public class OnHeapMemorySegmentTest : MemorySegmentTestBase
{
    protected override MemorySegment Allocate(int size, object? owner) =>
        MemorySegmentFactory.AllocateUnpooledSegment(size, owner);

    [Fact]
    public void TestHeapSegmentSpecifics()
    {
        byte[] buffer = new byte[411];
        var segment = new MemorySegment(buffer, null);

        Assert.False(segment.IsFreed);
        Assert.False(segment.IsOffHeap);
        Assert.Equal(buffer.Length, segment.Size);
        Assert.Same(buffer, segment.GetArray());
        Assert.Same(buffer, segment.GetHeapMemory());
        Assert.Throws<InvalidOperationException>(() => segment.GetAddress());

        segment.AsSpan(3, 4).Fill(1);
        Assert.Equal<byte[]>([0, 1, 1, 1, 1, 0], buffer[2..8]);

        segment.Free();
        Assert.Same(buffer, segment.GetArray());
    }
}
