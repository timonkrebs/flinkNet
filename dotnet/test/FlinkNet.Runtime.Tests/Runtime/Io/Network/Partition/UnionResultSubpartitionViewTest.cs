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

using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Tests.Runtime.Io.Network.Buffers;
using Xunit;

namespace FlinkNet.Tests.Runtime.Io.Network.Partition;

/// <summary>Tests for <see cref="UnionResultSubpartitionView"/>.</summary>
public class UnionResultSubpartitionViewTest
{
    private readonly UnionResultSubpartitionView _view;
    private readonly List<IBuffer> _buffers0 = CreateBuffers();
    private readonly TestingResultSubpartitionView _view0;
    private readonly List<IBuffer> _buffers1 = CreateBuffers();
    private readonly TestingResultSubpartitionView _view1;

    public UnionResultSubpartitionViewTest()
    {
        _view = new UnionResultSubpartitionView(new NoOpBufferAvailabilityListener(), 2);
        _view0 = new TestingResultSubpartitionView(_view, _buffers0);
        _view.NotifyViewCreated(0, _view0);
        _view1 = new TestingResultSubpartitionView(_view, _buffers1);
        _view.NotifyViewCreated(1, _view1);
    }

    private static List<IBuffer> CreateBuffers()
    {
        using BufferConsumer eventBuffer =
            BufferBuilderTestUtils.CreateEventBufferConsumer(10, BufferDataType.EventBuffer);
        return
        [
            BufferBuilderTestUtils.BuildSomeBuffer(10),
            BufferBuilderTestUtils.BuildSomeBuffer(10),
            eventBuffer.Build(),
        ];
    }

    [Fact]
    public void TestGetNextBuffer()
    {
        Assert.Equal(-1, _view.PeekNextBufferSubpartitionId());
        Assert.Null(_view.GetNextBuffer());
        _view0.NotifyDataAvailable();
        Assert.Equal(0, _view.PeekNextBufferSubpartitionId());
        BufferAndBacklog bufferAndBacklog = _view.GetNextBuffer()!;
        Assert.Same(_buffers0[0], bufferAndBacklog.Buffer);
        Assert.Equal(_buffers0.Count - 1, bufferAndBacklog.BuffersInBacklog);

        _view1.NotifyDataAvailable();
        Assert.Equal(0, _view.PeekNextBufferSubpartitionId());
        Assert.Same(_buffers0[1], _view.GetNextBuffer()!.Buffer);

        var buffers = new List<IBuffer>();
        while (_view.GetAvailabilityAndBacklog(true).IsAvailable)
        {
            buffers.Add(_view.GetNextBuffer()!.Buffer);
        }
        Assert.Equal(_buffers0.Count + _buffers1.Count - 2, buffers.Count);
        Assert.Equal(_buffers0.Skip(2), buffers.Where(_buffers0.Contains));
        Assert.Equal(_buffers1, buffers.Where(_buffers1.Contains));
    }

    [Fact]
    public void TestGetAvailabilityAndBacklog()
    {
        _view0.NotifyDataAvailable();
        _view1.NotifyDataAvailable();

        AssertAvailability(isCreditAvailable: false, isAvailable: false, hasBacklog: true);
        AssertAvailability(isCreditAvailable: true, isAvailable: true, hasBacklog: true);

        for (int i = 1; i < _buffers0.Count + _buffers1.Count; i++)
        {
            _view.GetNextBuffer();
        }

        AssertAvailability(isCreditAvailable: false, isAvailable: true, hasBacklog: false);
        AssertAvailability(isCreditAvailable: true, isAvailable: true, hasBacklog: false);
    }

    [Fact]
    public void TestReleaseAllResources()
    {
        Assert.False(_view.IsReleased);
        Assert.False(_view0.IsReleased);
        Assert.False(_view1.IsReleased);
        Assert.All(_buffers0.Concat(_buffers1), buffer => Assert.False(buffer.IsRecycled));

        // Verifies that cached buffers are also recycled.
        _view0.NotifyDataAvailable();

        _view.ReleaseAllResources();
        Assert.True(_view.IsReleased);
        Assert.True(_view0.IsReleased);
        Assert.True(_view1.IsReleased);
        Assert.All(_buffers0.Concat(_buffers1), buffer => Assert.True(buffer.IsRecycled));
    }

    [Fact]
    public void TestDataAvailableBeforeRegistration()
    {
        var listener = new AwaitableBufferAvailabilityListener();
        var view = new UnionResultSubpartitionView(listener, 2);
        var view0 = new TestingResultSubpartitionView(view, _buffers0);
        var view1 = new TestingResultSubpartitionView(view, _buffers1);

        view0.NotifyDataAvailable();
        Assert.Equal(0, listener.NumNotifications);
        AvailabilityWithBacklog availability = view.GetAvailabilityAndBacklog(true);
        Assert.Equal(0, availability.Backlog);
        Assert.False(availability.IsAvailable);

        view.NotifyViewCreated(0, view0);
        Assert.Equal(0, listener.NumNotifications);
        view.NotifyViewCreated(1, view1);
        Assert.Equal(1, listener.NumNotifications);
        availability = view.GetAvailabilityAndBacklog(true);
        Assert.True(availability.Backlog > 0);
        Assert.True(availability.IsAvailable);
    }

    // ---------------------------------------------------------------------------------------------
    // Not in Java
    // ---------------------------------------------------------------------------------------------

    /// <summary>The view only looks ahead by ten buffers.</summary>
    [Fact]
    public void TestCacheIsLimited()
    {
        IBuffer[] buffers =
            [.. Enumerable.Range(0, 25).Select(_ => BufferBuilderTestUtils.BuildSomeBuffer(1))];
        var view = new UnionResultSubpartitionView(new NoOpBufferAvailabilityListener(), 1);
        var subpartitionView = new TestingResultSubpartitionView(view, buffers);
        view.NotifyViewCreated(7, subpartitionView);
        Assert.Equal(0, view.GetNumberOfQueuedBuffers());
        subpartitionView.NotifyDataAvailable();
        Assert.Equal(10, view.GetNumberOfQueuedBuffers());
        Assert.Equal(10, view.UnsynchronizedGetNumberOfQueuedBuffers());

        for (int i = 0; i < buffers.Length; i++)
        {
            int remaining = buffers.Length - i;
            Assert.Equal(7, view.PeekNextBufferSubpartitionId());
            Assert.Equal(Math.Min(10, remaining), view.GetAvailabilityAndBacklog(true).Backlog);

            BufferAndBacklog next = view.GetNextBuffer()!;
            Assert.Same(buffers[i], next.Buffer);
            Assert.Equal(Math.Min(9, remaining - 1), next.BuffersInBacklog);
            Assert.Equal(
                remaining > 1 ? BufferDataType.DataBuffer : BufferDataType.None, next.NextDataType);
            Assert.Equal(i, next.SequenceNumber);
        }
        Assert.Equal(-1, view.PeekNextBufferSubpartitionId());
        Assert.Null(view.GetNextBuffer());
    }

    /// <summary>Another subpartition has to wait until the rest of the record has arrived.</summary>
    [Fact]
    public void TestRestOfRecordArrivesLater()
    {
        var listener = new AwaitableBufferAvailabilityListener();
        var view = new UnionResultSubpartitionView(listener, 2);
        IBuffer firstPart = BufferBuilderTestUtils.BuildSomeBuffer(1);
        IBuffer secondPart = BufferBuilderTestUtils.BuildSomeBuffer(1);
        secondPart.DataType = BufferDataType.DataBufferWithClearEnd;
        var view0 = new TestingResultSubpartitionView(view, [firstPart]);
        var view1 = new TestingResultSubpartitionView(view, _buffers1);
        view.NotifyViewCreated(0, view0);
        view.NotifyViewCreated(1, view1);
        view0.NotifyDataAvailable();
        view1.NotifyDataAvailable();
        Assert.Equal(1, listener.NumNotifications);
        Assert.Same(firstPart, view.GetNextBuffer()!.Buffer);
        Assert.Null(view.GetNextBuffer());
        Assert.False(view.GetAvailabilityAndBacklog(true).IsAvailable);

        view0.Add(secondPart);
        view0.NotifyDataAvailable();

        Assert.Equal(2, listener.NumNotifications);
        Assert.Same(secondPart, view.GetNextBuffer()!.Buffer);
        Assert.Same(_buffers1[0], view.GetNextBuffer()!.Buffer);
    }

    /// <summary>The reader is notified if there is something new to read, and only once.</summary>
    [Fact]
    public void TestNotifications()
    {
        var listener = new AwaitableBufferAvailabilityListener();
        var view = new UnionResultSubpartitionView(listener, 2);
        var view0 = new TestingResultSubpartitionView(view, []);
        var view1 = new TestingResultSubpartitionView(view, _buffers1);
        view.NotifyViewCreated(1, view1);
        view1.NotifyDataAvailable();
        Assert.Equal(0, listener.NumNotifications); // not all of the subpartitions are known yet

        view.NotifyViewCreated(0, view0);
        Assert.True(view.GetAvailabilityAndBacklog(true).IsAvailable);
        view1.NotifyDataAvailable();
        view0.Add(_buffers0[2]);
        view0.NotifyDataAvailable();
        Assert.Equal(0, listener.NumNotifications); // some buffers are already available

        while (view.GetNextBuffer() is not null)
        {
        }
        view1.NotifyDataAvailable();
        Assert.Equal(0, listener.NumNotifications); // there is no new buffer

        view0.Add(_buffers0[0]);
        view0.NotifyDataAvailable();
        Assert.Equal(1, listener.NumNotifications);
    }

    /// <summary>A view can notify that it has data although all of it has already been read. The others are
    /// still read then.</summary>
    [Fact]
    public void TestNotificationWithoutData()
    {
        var listener = new AwaitableBufferAvailabilityListener();
        var view = new UnionResultSubpartitionView(listener, 2);
        var view0 = new TestingResultSubpartitionView(view, []);
        var view1 = new TestingResultSubpartitionView(view, _buffers1);
        view.NotifyViewCreated(0, view0);
        view0.NotifyDataAvailable();
        view.NotifyViewCreated(1, view1);

        view1.NotifyDataAvailable();

        Assert.Equal(1, listener.NumNotifications);
        Assert.Same(_buffers1[0], view.GetNextBuffer()!.Buffer);
    }

    [Fact]
    public void TestReleaseTwice()
    {
        var view = new UnionResultSubpartitionView(new NoOpBufferAvailabilityListener(), 3);
        var view0 = new TestingResultSubpartitionView(view, CreateBuffers());
        var view1 = new TestingResultSubpartitionView(view, CreateBuffers());
        view.NotifyViewCreated(0, view0);
        view1.NotifyDataAvailable(); // before it is registered

        view.ReleaseAllResources();
        view.ReleaseAllResources();
        _view0.NotifyDataAvailable();
        _view.ReleaseAllResources();
        _view.ReleaseAllResources();

        Assert.Equal([1, 1, 1], new[] { view0, view1, _view0 }.Select(released => released.NumReleases));
        Assert.Equal(0, _view.GetNumberOfQueuedBuffers());

        // registered after the notification
        view = new UnionResultSubpartitionView(new NoOpBufferAvailabilityListener(), 1);
        view0 = new TestingResultSubpartitionView(view, CreateBuffers());
        view0.NotifyDataAvailable();
        view.NotifyViewCreated(0, view0);
        Assert.Equal(3, view.GetNumberOfQueuedBuffers());
        view.ReleaseAllResources();
        Assert.Equal(1, view0.NumReleases);
    }

    [Fact]
    public void TestDelegations()
    {
        Assert.Null(_view.GetFailureCause());
        _view1.FailureCause = new IOException("test");
        Assert.Same(_view1.FailureCause, _view.GetFailureCause());

        _view.NotifyNewBufferSize(42);
        Assert.Equal((42, 42), (_view0.BufferSize, _view1.BufferSize));

        // only used by partitions that this view does not support yet
        Assert.Throws<NotSupportedException>(_view.NotifyDataAvailable);
        Assert.Throws<NotSupportedException>(() => _view.NotifyPriorityEvent(0));
        Assert.Throws<NotSupportedException>(_view.ResumeConsumption);
        Assert.Throws<NotSupportedException>(_view.AcknowledgeAllDataProcessed);
        Assert.Throws<ArgumentException>(() => new AvailabilityWithBacklog(false, -1));
    }

    private void AssertAvailability(bool isCreditAvailable, bool isAvailable, bool hasBacklog)
    {
        AvailabilityWithBacklog availability = _view.GetAvailabilityAndBacklog(isCreditAvailable);
        Assert.Equal(isAvailable, availability.IsAvailable);
        Assert.Equal(hasBacklog, availability.Backlog > 0);
    }
}
