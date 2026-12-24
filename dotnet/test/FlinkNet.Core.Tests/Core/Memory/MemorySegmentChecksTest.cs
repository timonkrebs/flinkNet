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

/// <summary>Tests for the sanity checks of the memory segments.</summary>
public class MemorySegmentChecksTest
{
    [Fact]
    public void TestHeapNullBuffer() =>
        Assert.Throws<ArgumentNullException>(() => new MemorySegment(null!, new object()));

    [Fact]
    public void TestSwapWithTooSmallBuffer()
    {
        MemorySegment segment = MemorySegmentFactory.Wrap([1, 2, 3, 4]);
        MemorySegment other = MemorySegmentFactory.Wrap([5, 6, 7, 8]);

        Assert.Throws<IndexOutOfRangeException>(() => segment.SwapBytes(new byte[3], other, 0, 0, 4));
        Assert.Equal<byte[]>([1, 2, 3, 4], segment.GetArray());
        Assert.Equal<byte[]>([5, 6, 7, 8], other.GetArray());
    }
}
