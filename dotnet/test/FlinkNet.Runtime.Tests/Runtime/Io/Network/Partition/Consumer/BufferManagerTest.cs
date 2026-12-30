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

using FlinkNet.Runtime.Execution;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Tests.Runtime.Io.Network.Buffers;
using FlinkNet.Tests.TestUtils;
using Xunit;

namespace FlinkNet.Tests.Runtime.Io.Network.Partition.Consumer;

/// <summary>Not in Java: tests for the <see cref="BufferManager"/> of a channel that reads its recovered
/// state. It has two exclusive buffers and can use one floating buffer.</summary>
public sealed class BufferManagerTest : IDisposable
{
    private const int NumBuffers = 3;

    private readonly NetworkBufferPool _globalPool = new(NumBuffers, 32);

    private readonly IBufferPool _floatingPool;

    private readonly LocalRecoveredInputChannel _channel;

    private readonly BufferManager _manager;

    public BufferManagerTest()
    {
        _floatingPool = _globalPool.CreateBufferPool(1, 1);
        _channel = CreateChannel(_floatingPool);
        _manager = new BufferManager(_globalPool, _channel, numRequiredBuffers: 0);
    }

    /// <summary>All buffers must be back in their pools after a test.</summary>
    public void Dispose()
    {
        ReleaseChannel();
        _floatingPool.LazyDestroy();
        Assert.Equal(NumBuffers, _globalPool.NumberOfAvailableMemorySegments);
        _globalPool.Destroy();
    }

    [Fact]
    public void TestWaitForFloatingBuffer()
    {
        IBuffer buffer = _manager.RequestBufferBlocking();
        for (int i = 0; i < 3; i++)
        {
            BlockingRequest request = StartRequest();
            buffer.RecycleBuffer();
            buffer = request.GetBuffer();
            Assert.Same(_floatingPool, buffer.Recycler);
        }

        buffer.RecycleBuffer();
        Assert.Equal(1, _floatingPool.NumberOfAvailableMemorySegments);
    }

    /// <summary>The channel keeps a floating buffer that it no longer needs for the next request.</summary>
    [Fact]
    public void TestUseUnneededFloatingBuffer()
    {
        IBuffer[] buffers = GetUnneededFloatingBuffer();

        IBuffer buffer = _manager.RequestBufferBlocking();

        Assert.Same(_floatingPool, buffer.Recycler);
        Assert.Equal(0, _manager.GetNumberOfAvailableBuffers());
        Assert.All([.. buffers, buffer], used => used.RecycleBuffer());
        Assert.Equal(1, _floatingPool.NumberOfAvailableMemorySegments);
        Assert.Equal(2, _manager.GetNumberOfAvailableBuffers());
    }

    /// <summary>The channel gives the floating buffer back as soon as it has enough exclusive
    /// buffers.</summary>
    [Fact]
    public void TestExclusiveBufferReplacesFloatingBuffer()
    {
        IBuffer[] buffers = GetUnneededFloatingBuffer();

        buffers[0].RecycleBuffer();

        Assert.Equal(1, _floatingPool.NumberOfAvailableMemorySegments);
        Assert.Equal(1, _manager.GetNumberOfAvailableBuffers());
        buffers[1].RecycleBuffer();
        Assert.Equal(2, _manager.GetNumberOfAvailableBuffers());
    }

    [Fact]
    public void TestReleaseFloatingBuffers()
    {
        IBuffer[] buffers = GetUnneededFloatingBuffer();

        _manager.ReleaseFloatingBuffers();
        _manager.ReleaseFloatingBuffers();

        Assert.Equal(1, _floatingPool.NumberOfAvailableMemorySegments);
        Assert.Equal(0, _manager.GetNumberOfAvailableBuffers());
        Assert.All(buffers, buffer => buffer.RecycleBuffer());
        Assert.Equal(2, _manager.GetNumberOfAvailableBuffers());
    }

    [Fact]
    public void TestReleaseAllBuffers()
    {
        IBuffer[] buffers = GetUnneededFloatingBuffer();
        buffers[1].RecycleBuffer();
        IBuffer floatingBuffer = _floatingPool.RequestBuffer()!;

        // the received buffers of the channel, and those that it could still use
        _channel.ReleaseAllResources();
        _manager.ReleaseAllBuffers([buffers[0], floatingBuffer]);

        Assert.Equal(1, _floatingPool.NumberOfAvailableMemorySegments);
        Assert.Equal(2, _globalPool.NumberOfAvailableMemorySegments);
        Assert.Equal(0, _manager.GetNumberOfAvailableBuffers());
    }

    [Fact]
    public void TestReleaseUnneededFloatingBuffer()
    {
        IBuffer[] buffers = GetUnneededFloatingBuffer();

        ReleaseChannel();

        Assert.Equal(1, _floatingPool.NumberOfAvailableMemorySegments);
        Assert.All(buffers, buffer => buffer.RecycleBuffer()); // to the global pool
        Assert.Equal(2, _globalPool.NumberOfAvailableMemorySegments);
    }

    /// <summary>The channel leaves a floating buffer in the pool if it has enough exclusive buffers in the
    /// meantime. Afterwards, it can wait for one again.</summary>
    [Fact]
    public void TestRefuseFloatingBuffer()
    {
        IBuffer[] buffers = RequestAllBuffers();
        BlockingRequest request = StartRequest();
        buffers[0].RecycleBuffer();
        buffers[0] = request.GetBuffer();
        buffers[1].RecycleBuffer();

        buffers[2].RecycleBuffer();
        Assert.Equal(1, _floatingPool.NumberOfAvailableMemorySegments);
        Assert.Equal(1, _manager.GetNumberOfAvailableBuffers());

        buffers[1] = _manager.RequestBufferBlocking();
        buffers[2] = _manager.RequestBufferBlocking();
        request = StartRequest();
        buffers[2].RecycleBuffer();
        buffers[2] = request.GetBuffer();
        Assert.All(buffers, buffer => buffer.RecycleBuffer());
    }

    /// <summary>Who waits for a buffer has to stop if the channel is released, and the buffer stays in the
    /// pool.</summary>
    [Fact]
    public void TestReleaseWhileWaiting()
    {
        IBuffer floatingBuffer = _manager.RequestBufferBlocking();
        BlockingRequest request = StartRequest();

        ReleaseChannel();

        Assert.Throws<CancelTaskException>(request.GetBuffer);
        floatingBuffer.RecycleBuffer();
        Assert.Equal(1, _floatingPool.NumberOfAvailableMemorySegments);
        Assert.Throws<CancelTaskException>(_manager.RequestBufferBlocking);
    }

    [Fact]
    public void TestUnexpectedNotification()
    {
        IBuffer buffer = BufferBuilderTestUtils.BuildSomeBuffer();

        Assert.False(_manager.NotifyBufferAvailable(buffer));

        Assert.False(buffer.IsRecycled);
        IOException exception = Assert.Throws<IOException>(_channel.GetNextBuffer);
        Assert.IsType<InvalidOperationException>(exception.InnerException);
    }

    /// <summary>The state of the pool changes between the request and the start of the waiting.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void TestPoolChangesBeforeWaiting(bool isDestroyed)
    {
        var manager = new BufferManager(
            _globalPool, CreateChannel(new ChangingBufferPool(isDestroyed)), numRequiredBuffers: 0);

        if (isDestroyed)
        {
            Assert.Equal(
                "Local buffer pool has already been released.",
                Assert.Throws<CancelTaskException>(manager.RequestBufferBlocking).Message);
        }
        else
        {
            Assert.NotNull(manager.RequestBufferBlocking());
        }
    }

    [Fact]
    public void TestNumberOfBuffers()
    {
        Assert.ThrowsAny<ArgumentException>(() => new BufferManager(_globalPool, _channel, -1));
        Assert.ThrowsAny<ArgumentException>(() => _manager.RequestExclusiveBuffers(-1));
        _manager.RequestExclusiveBuffers(0);
        Assert.Equal(0, _manager.GetNumberOfAvailableBuffers());
        Assert.Null(_manager.RequestBuffer());
    }

    /// <summary>Requests both exclusive buffers and the floating one.</summary>
    private IBuffer[] RequestAllBuffers()
    {
        _manager.RequestExclusiveBuffers(2);
        IBuffer[] buffers =
        [
            _manager.RequestBufferBlocking(),
            _manager.RequestBufferBlocking(),
            _manager.RequestBufferBlocking(),
        ];
        Assert.Equal([_manager, _manager, _floatingPool], buffers.Select(buffer => buffer.Recycler));
        return buffers;
    }

    /// <summary>Recycles an exclusive buffer while a request waits for a floating one. So the channel gets
    /// the floating buffer when nobody waits for it any more.</summary>
    /// <returns>the exclusive buffers, which are both in use</returns>
    private IBuffer[] GetUnneededFloatingBuffer()
    {
        IBuffer[] buffers = RequestAllBuffers();
        BlockingRequest request = StartRequest();
        buffers[0].RecycleBuffer();
        buffers[0] = request.GetBuffer();
        Assert.Same(_manager, buffers[0].Recycler);
        Assert.Equal(0, _manager.GetNumberOfAvailableBuffers());

        buffers[2].RecycleBuffer();

        Assert.Equal(1, _manager.GetNumberOfAvailableBuffers());
        Assert.Equal(0, _floatingPool.NumberOfAvailableMemorySegments);
        return buffers[..2];
    }

    private void ReleaseChannel()
    {
        _channel.ReleaseAllResources();
        _manager.ReleaseAllBuffers([]);
    }

    private BlockingRequest StartRequest()
    {
        var request = new BlockingRequest(_manager);
        request.WaitUntilWaiting();
        return request;
    }

    private static LocalRecoveredInputChannel CreateChannel(IBufferPool bufferPool)
    {
        SingleInputGate gate = new SingleInputGateBuilder { BufferPoolFactory = () => bufferPool }.Build();
        LocalRecoveredInputChannel channel = new InputChannelBuilder().BuildLocalRecoveredChannel(gate);
        gate.SetInputChannels(channel);
        gate.Setup();
        return channel;
    }

    /// <summary>A thread that waits for a buffer.</summary>
    private sealed class BlockingRequest
    {
        private readonly TestThread _thread;

        private IBuffer? _buffer;

        public BlockingRequest(BufferManager manager) =>
            _thread = TestThread.Start(() => _buffer = manager.RequestBufferBlocking());

        public void WaitUntilWaiting() => _thread.WaitUntilWaiting();

        public IBuffer GetBuffer()
        {
            _thread.Sync();
            return _buffer!;
        }
    }

    /// <summary>A pool that gets a buffer, or is destroyed, right before a listener can be added.</summary>
    private sealed class ChangingBufferPool(bool isDestroyed) : NoOpBufferPool
    {
        private bool _isChanged;

        public override bool IsDestroyed => _isChanged && isDestroyed;

        public override IBuffer? RequestBuffer() =>
            _isChanged ? BufferBuilderTestUtils.BuildSomeBuffer() : null;

        public override bool AddBufferListener(IBufferListener listener)
        {
            _isChanged = true;
            return false;
        }
    }
}
