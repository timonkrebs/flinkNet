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

using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.Operators.Coordination;
using FlinkNet.Streaming.Runtime.Tasks;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Streaming.Runtime.Tasks;

/// <summary>Tests for the <see cref="OperatorEventDispatcherImpl"/>. Not in Java.</summary>
public class OperatorEventDispatcherImplTest
{
    private readonly RecordingTaskOperatorEventGateway _toCoordinator = new();

    private readonly OperatorEventDispatcherImpl _dispatcher;

    public OperatorEventDispatcherImplTest() => _dispatcher = new(_toCoordinator);

    [Fact]
    public void TestDispatchesEventsToTheirOperator()
    {
        var first = new RecordingHandler();
        var second = new RecordingHandler();
        var firstId = new OperatorID();
        var secondId = new OperatorID();
        _dispatcher.RegisterEventHandler(firstId, first);
        _dispatcher.RegisterEventHandler(secondId, second);

        _dispatcher.DispatchEventToHandlers(secondId, new AcknowledgeCheckpointEvent(1));
        _dispatcher.DispatchEventToHandlers(firstId, new AcknowledgeCheckpointEvent(2));
        _dispatcher.DispatchEventToHandlers(secondId, new AcknowledgeCheckpointEvent(3));

        Assert.Equal([new AcknowledgeCheckpointEvent(2)], first.Events);
        Assert.Equal([new AcknowledgeCheckpointEvent(1), new AcknowledgeCheckpointEvent(3)], second.Events);
        Assert.Equal([firstId, secondId], _dispatcher.RegisteredOperators.ToHashSet());
    }

    [Fact]
    public void TestOperatorWithoutHandler()
    {
        var id = new OperatorID();

        var e = Assert.Throws<FlinkException>(
            () => _dispatcher.DispatchEventToHandlers(id, new AcknowledgeCheckpointEvent(1)));

        Assert.Equal($"Operator not registered for operator events: {id}", e.Message);
    }

    [Fact]
    public void TestOnlyOneHandlerPerOperator()
    {
        var id = new OperatorID();
        _dispatcher.RegisterEventHandler(id, new RecordingHandler());

        var e = Assert.Throws<InvalidOperationException>(
            () => _dispatcher.RegisterEventHandler(id, new RecordingHandler()));

        Assert.Equal($"already a handler registered for this operatorId: {id}", e.Message);
    }

    [Fact]
    public void TestSendsEventsWithTheOperator()
    {
        var id = new OperatorID();

        _dispatcher.GetOperatorEventGateway(id).SendEventToCoordinator(new AcknowledgeCheckpointEvent(4));

        Assert.Equal([(id, new AcknowledgeCheckpointEvent(4))], _toCoordinator.Events);
    }

    /// <summary>Only the events that say so may get lost.</summary>
    [Fact]
    public void TestEventsAreNotLossTolerant()
    {
        IOperatorEvent @event = new AcknowledgeCheckpointEvent(1);

        Assert.False(@event.IsLossTolerant);
    }

    private sealed class RecordingHandler : IOperatorEventHandler
    {
        public List<IOperatorEvent> Events { get; } = [];

        public void HandleOperatorEvent(IOperatorEvent @event) => Events.Add(@event);
    }
}
