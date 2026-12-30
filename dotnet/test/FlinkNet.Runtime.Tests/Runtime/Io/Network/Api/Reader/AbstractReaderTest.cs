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
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Io.Network.Api.Reader;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Runtime.Util.Event;
using FlinkNet.Tests.Runtime.Io.Network.Partition.Consumer;
using Xunit;

namespace FlinkNet.Tests.Runtime.Io.Network.Api.Reader;

/// <summary>Tests for the event handling behaviour.</summary>
public class AbstractReaderTest
{
    [Fact]
    public void TestTaskEvent()
    {
        var reader = new MockReader(CreateInputGate(1));

        var listener1 = new CountingListener();
        var listener2 = new CountingListener();
        var listener3 = new CountingListener();

        reader.RegisterTaskEventListener(listener1, typeof(TestTaskEvent1));
        reader.RegisterTaskEventListener(listener2, typeof(TestTaskEvent2));
        reader.RegisterTaskEventListener(listener3, typeof(TaskEvent));

        Assert.False(reader.HandleEvent(new TestTaskEvent1())); // for listener1 only
        Assert.False(reader.HandleEvent(new TestTaskEvent2())); // for listener2 only

        Assert.Equal(1, listener1.Count);
        Assert.Equal(1, listener2.Count);
        Assert.Equal(0, listener3.Count);

        // not in Java
        reader.Publish(new TestTaskEvent1());
        Assert.Equal(2, listener1.Count);
    }

    [Fact]
    public void TestEndOfPartitionEvent()
    {
        var reader = new MockReader(CreateInputGate(1));

        Assert.True(reader.HandleEvent(EndOfPartitionEvent.Instance));

        // not in Java
        IOException exception =
            Assert.Throws<IOException>(() => reader.HandleEvent(new EndOfData(StopMode.Drain)));
        Assert.IsType<InvalidOperationException>(exception.InnerException);
        Assert.Contains("Received unexpected event", exception.Message);
    }

    /// <summary>Ensure that all end of superstep event related methods throw an exception when used with a
    /// non-iterative reader.</summary>
    [Fact]
    public void TestExceptionsNonIterativeReader()
    {
        var reader = new MockReader(CreateInputGate(4));

        // Non-iterative reader cannot reach end of superstep
        Assert.False(reader.HasReachedEndOfSuperstep);

        Assert.Throws<InvalidOperationException>(reader.StartNextSuperstep);

        IOException exception =
            Assert.Throws<IOException>(() => reader.HandleEvent(EndOfSuperstepEvent.Instance));
        Assert.IsType<InvalidOperationException>(exception.InnerException);
    }

    [Fact]
    public void TestEndOfSuperstepEventLogic()
    {
        const int NumberOfInputChannels = 4;
        var reader = new MockReader(CreateInputGate(NumberOfInputChannels));

        reader.SetIterativeReader();

        // The first superstep does not need not to be explicitly started
        Assert.Throws<InvalidOperationException>(reader.StartNextSuperstep);

        EndOfSuperstepEvent eos = EndOfSuperstepEvent.Instance;

        // One end of superstep event for each input channel. The superstep finishes with the last received
        // event.
        for (int i = 0; i < NumberOfInputChannels - 1; i++)
        {
            Assert.False(reader.HandleEvent(eos));
            Assert.False(reader.HasReachedEndOfSuperstep);
        }

        Assert.True(reader.HandleEvent(eos));
        Assert.True(reader.HasReachedEndOfSuperstep);

        Assert.Throws<IOException>(() => reader.HandleEvent(eos));

        // Start next superstep.
        reader.StartNextSuperstep();
        Assert.False(reader.HasReachedEndOfSuperstep);
    }

    private static SingleInputGate CreateInputGate(int numberOfInputChannels) =>
        new SingleInputGateBuilder { NumberOfChannels = numberOfInputChannels }.Build();

    // ------------------------------------------------------------------------

    private abstract class EmptyTaskEvent : TaskEvent
    {
        public override void Write(IDataOutputView output)
        {
        }

        public override void Read(IDataInputView input)
        {
        }
    }

    private sealed class TestTaskEvent1 : EmptyTaskEvent;

    private sealed class TestTaskEvent2 : EmptyTaskEvent;

    private sealed class CountingListener : IEventListener<TaskEvent>
    {
        public int Count { get; private set; }

        public void OnEvent(TaskEvent @event) => Count++;
    }

    private sealed class MockReader(InputGate inputGate) : AbstractReader(inputGate)
    {
        public new bool HandleEvent(AbstractEvent @event) => base.HandleEvent(@event);
    }
}
