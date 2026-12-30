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
using FlinkNet.Runtime.Event;
using FlinkNet.Runtime.Io.Network;
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Runtime.Util.Event;
using FlinkNet.Tests.Runtime.Io.Network.Util;
using Xunit;

namespace FlinkNet.Tests.Runtime.Io.Network;

/// <summary>Basic tests for <see cref="TaskEventDispatcher"/>.</summary>
public class TaskEventDispatcherTest
{
    [Fact]
    public void RegisterPartitionTwice()
    {
        var partitionId = new ResultPartitionID();
        var ted = new TaskEventDispatcher();
        ted.RegisterPartition(partitionId);
        var eventListener = new OneShotEventListener(new TestTaskEvent());
        ted.SubscribeToEvent(partitionId, eventListener, typeof(TestTaskEvent));

        InvalidOperationException exception =
            Assert.Throws<InvalidOperationException>(() => ted.RegisterPartition(partitionId));
        Assert.Contains("already registered at task event dispatcher", exception.Message);

        // not in Java, which forgets the listeners
        Assert.True(ted.Publish(partitionId, eventListener.Expected));
        Assert.True(eventListener.Fired);
    }

    [Fact]
    public void SubscribeToEventNotRegistered()
    {
        var ted = new TaskEventDispatcher();
        InvalidOperationException exception = Assert.Throws<InvalidOperationException>(
            () => ted.SubscribeToEvent(
                new ResultPartitionID(), new ZeroShotEventListener(), typeof(TaskEvent)));
        Assert.Contains("not registered at task event dispatcher", exception.Message);
    }

    /// <summary>Tests <see cref="TaskEventDispatcher.Publish"/> and
    /// <see cref="TaskEventDispatcher.SubscribeToEvent"/> methods.</summary>
    [Fact]
    public void PublishSubscribe()
    {
        var partitionId1 = new ResultPartitionID();
        var partitionId2 = new ResultPartitionID();
        var ted = new TaskEventDispatcher();

        var event1 = new TestTaskEvent();
        var event2 = new OtherTaskEvent();
        Assert.False(ted.Publish(partitionId1, event1));

        ted.RegisterPartition(partitionId1);
        ted.RegisterPartition(partitionId2);

        // no event listener subscribed yet, but the event is forwarded to a TaskEventHandler
        Assert.True(ted.Publish(partitionId1, event1));

        var eventListener1a = new OneShotEventListener(event1);
        var eventListener3 = new OneShotEventListener(event2);
        ted.SubscribeToEvent(partitionId1, eventListener1a, typeof(TestTaskEvent));
        ted.SubscribeToEvent(partitionId2, new ZeroShotEventListener(), typeof(TestTaskEvent));
        ted.SubscribeToEvent(partitionId1, new ZeroShotEventListener(), typeof(TaskEvent));
        ted.SubscribeToEvent(partitionId1, eventListener3, typeof(OtherTaskEvent));

        Assert.True(ted.Publish(partitionId1, event1));
        Assert.True(eventListener1a.Fired);
        Assert.False(eventListener3.Fired);

        // publish another event, verify that only the right subscriber is called
        Assert.True(ted.Publish(partitionId1, event2));
        Assert.True(eventListener3.Fired);
    }

    [Fact]
    public void UnregisterPartition()
    {
        var partitionId1 = new ResultPartitionID();
        var partitionId2 = new ResultPartitionID();
        var ted = new TaskEventDispatcher();

        var @event = new TestTaskEvent();
        Assert.False(ted.Publish(partitionId1, @event));

        ted.RegisterPartition(partitionId1);
        ted.RegisterPartition(partitionId2);

        var eventListener1a = new OneShotEventListener(@event);
        var eventListener2 = new OneShotEventListener(@event);
        ted.SubscribeToEvent(partitionId1, eventListener1a, typeof(TestTaskEvent));
        ted.SubscribeToEvent(partitionId2, new ZeroShotEventListener(), typeof(TestTaskEvent));
        ted.SubscribeToEvent(partitionId1, eventListener2, typeof(TestTaskEvent));

        ted.UnregisterPartition(partitionId2);
        // it doesn't matter if the partition is not registered
        ted.UnregisterPartition(partitionId2);

        // publish something for partitionId1 triggering all according listeners
        Assert.True(ted.Publish(partitionId1, @event));
        Assert.True(eventListener1a.Fired);
        Assert.True(eventListener2.Fired);

        // now publish something for partitionId2 which should not trigger any listeners
        Assert.False(ted.Publish(partitionId2, @event));
    }

    [Fact]
    public void ClearAll()
    {
        var partitionId = new ResultPartitionID();
        var ted = new TaskEventDispatcher();
        ted.RegisterPartition(partitionId);

        ted.SubscribeToEvent(partitionId, new ZeroShotEventListener(), typeof(TestTaskEvent));

        ted.ClearAll();

        Assert.False(ted.Publish(partitionId, new TestTaskEvent()));
    }

    private sealed class OtherTaskEvent : TaskEvent
    {
        public override void Write(IDataOutputView output)
        {
        }

        public override void Read(IDataInputView input)
        {
        }
    }

    /// <summary>Event listener that expects a given <see cref="TaskEvent"/> once in its <see cref="OnEvent"/>
    /// call and will fail for any subsequent call.</summary>
    private sealed class OneShotEventListener(TaskEvent expected) : IEventListener<TaskEvent>
    {
        public TaskEvent Expected => expected;

        public bool Fired { get; private set; }

        public void OnEvent(TaskEvent actual)
        {
            Assert.False(Fired);
            Fired = true;
            Assert.Same(expected, actual);
        }
    }

    /// <summary>Event listener which ensures that it's <see cref="OnEvent"/> method is never
    /// called.</summary>
    private sealed class ZeroShotEventListener : IEventListener<TaskEvent>
    {
        public void OnEvent(TaskEvent actual) => Assert.Fail("Should never fire");
    }
}
