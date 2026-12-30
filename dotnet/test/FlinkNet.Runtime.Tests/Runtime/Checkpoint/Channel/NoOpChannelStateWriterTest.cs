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

using FlinkNet.Runtime.Checkpoint.Channel;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Util;
using Xunit;
using static FlinkNet.Tests.Runtime.Io.Network.Buffers.BufferBuilderTestUtils;

namespace FlinkNet.Tests.Runtime.Checkpoint.Channel;

/// <summary>Not in Java: the writer that writes nothing still has to recycle the buffers that it
/// gets.</summary>
public class NoOpChannelStateWriterTest
{
    private readonly IBuffer[] _buffers = [BuildSomeBuffer(1), BuildSomeBuffer(2)];

    [Fact]
    public void TestAddInputData()
    {
        IChannelStateWriter.NoOp.AddInputData(
            1,
            new InputChannelInfo(0, 0),
            0,
            CloseableIterators.OfElements(buffer => buffer.RecycleBuffer(), _buffers));

        Assert.All(_buffers, buffer => Assert.True(buffer.IsRecycled));
    }

    [Fact]
    public void TestAddOutputData()
    {
        IChannelStateWriter.NoOp.AddOutputData(1, new ResultSubpartitionInfo(0, 0), 0, _buffers);

        Assert.All(_buffers, buffer => Assert.True(buffer.IsRecycled));
    }

    [Fact]
    public void TestAddOutputDataFuture()
    {
        var future = new TaskCompletionSource<IReadOnlyList<IBuffer>>();
        IChannelStateWriter.NoOp.AddOutputDataFuture(1, new ResultSubpartitionInfo(0, 0), 0, future.Task);
        Assert.All(_buffers, buffer => Assert.False(buffer.IsRecycled));

        future.SetResult(_buffers);
        Assert.All(_buffers, buffer => Assert.True(buffer.IsRecycled));
    }

    [Fact]
    public void TestFailedFuture()
    {
        var future = new TaskCompletionSource<IReadOnlyList<IBuffer>>();
        IChannelStateWriter.NoOp.AddOutputDataFuture(1, new ResultSubpartitionInfo(0, 0), 0, future.Task);

        future.SetException(new IOException("test"));
        Assert.All(_buffers, buffer => Assert.False(buffer.IsRecycled));
    }
}
