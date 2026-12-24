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

/// <summary><see cref="MemorySegmentFactory"/> test.</summary>
public class MemorySegmentFactoryTest
{
    [Fact]
    public void TestWrap()
    {
        byte[] data = [1, 2, 3, 4, 5];
        MemorySegment segment = MemorySegmentFactory.Wrap(data);

        Assert.Same(data, segment.GetArray());
        segment.Put(0, 9);
        Assert.Equal(9, data[0]);
    }

    [Fact]
    public void TestWrapCopyChangingData()
    {
        byte[] data = [1, 2, 3, 4, 5];
        byte[] changingData = (byte[])data.Clone();
        MemorySegment segment = MemorySegmentFactory.WrapCopy(changingData, 0, changingData.Length);
        changingData[0]++;
        Assert.Equal(data, segment.GetHeapMemory());
    }

    [Fact]
    public void TestWrapPartialCopy()
    {
        byte[] data = [1, 2, 3, 5, 6];
        Assert.Equal<byte[]>([1, 2], MemorySegmentFactory.WrapCopy(data, 0, data.Length / 2).GetArray());
        Assert.Equal<byte[]>([3, 5, 6], MemorySegmentFactory.WrapCopy(data, 2, data.Length).GetArray());
    }

    [Fact]
    public void TestWrapCopyEmpty() =>
        Assert.Equal(0, MemorySegmentFactory.WrapCopy([], 0, 0).Size);

    [Fact]
    public void TestWrapCopyWrongStart()
    {
        Assert.Throws<ArgumentException>(() => MemorySegmentFactory.WrapCopy([1, 2, 3], 10, 3));
        Assert.Throws<ArgumentException>(() => MemorySegmentFactory.WrapCopy([1, 2, 3], -1, 3));
    }

    [Fact]
    public void TestWrapCopyWrongEnd() =>
        Assert.Throws<ArgumentException>(() => MemorySegmentFactory.WrapCopy([1, 2, 3], 0, 10));

    [Fact]
    public void TestWrapInt() =>
        Assert.Equal<byte[]>([1, 2, 3, 4], MemorySegmentFactory.WrapInt(0x01020304).GetArray());

    [Fact]
    public void TestNegativeSize()
    {
        Assert.Throws<OverflowException>(() => MemorySegmentFactory.AllocateUnpooledSegment(-1));
        Assert.Throws<ArgumentOutOfRangeException>(
            () => MemorySegmentFactory.AllocateUnpooledOffHeapMemory(-1));
    }
}
