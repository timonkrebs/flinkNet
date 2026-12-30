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

using FlinkNet.Runtime.Event;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Runtime.Util.Event;

namespace FlinkNet.Runtime.Io.Network.Api.Reader;

/// <summary>A basic reader implementation, which wraps an input gate and handles events.</summary>
public abstract class AbstractReader(InputGate inputGate) : IReaderBase
{
    /// <summary>The task event handler to manage task event subscriptions.</summary>
    private readonly TaskEventHandler _taskEventHandler = new();

    /// <summary>Flag indicating whether this reader allows iteration events.</summary>
    private bool _isIterative;

    /// <summary>The current number of end of superstep events (reset for each superstep). A superstep is
    /// finished after an end of superstep event has been received for each input channel.</summary>
    private int _currentNumberOfEndOfSuperstepEvents;

    /// <summary>The input gate to read from.</summary>
    protected InputGate InputGate { get; } = inputGate;

    public virtual bool IsFinished => InputGate.IsFinished;

    // ------------------------------------------------------------------------
    // Events
    // ------------------------------------------------------------------------

    public void RegisterTaskEventListener(IEventListener<TaskEvent> listener, Type eventType) =>
        _taskEventHandler.Subscribe(listener, eventType);

    public void SendTaskEvent(TaskEvent @event) => InputGate.SendTaskEvent(@event);

    /// <summary>Handles the event and returns whether the reader reached an end-of-stream event (either the
    /// end of the whole stream or the end of an superstep).</summary>
    protected bool HandleEvent(AbstractEvent @event)
    {
        try
        {
            switch (@event)
            {
                // This event is also checked at the (single) input gate to release the respective
                // channel, at which it was received.
                case EndOfPartitionEvent:
                    return true;

                case EndOfSuperstepEvent:
                    return IncrementEndOfSuperstepEventAndCheck();

                case TaskEvent taskEvent:
                    _taskEventHandler.Publish(taskEvent);
                    return false;

                default:
                    throw new InvalidOperationException(
                        $"Received unexpected event of type {@event.GetType()} at reader.");
            }
        }
        catch (Exception e)
        {
            throw new IOException($"Error while handling event of type {@event.GetType()}: {e.Message}", e);
        }
    }

    public void Publish(TaskEvent @event) => _taskEventHandler.Publish(@event);

    // ------------------------------------------------------------------------
    // Iterations
    // ------------------------------------------------------------------------

    public void SetIterativeReader() => _isIterative = true;

    public void StartNextSuperstep()
    {
        if (!_isIterative)
        {
            throw new InvalidOperationException("Tried to start next superstep in a non-iterative reader.");
        }
        if (_currentNumberOfEndOfSuperstepEvents != InputGate.NumberOfInputChannels)
        {
            throw new InvalidOperationException(
                "Tried to start next superstep before reaching end of previous superstep.");
        }

        _currentNumberOfEndOfSuperstepEvents = 0;
    }

    public bool HasReachedEndOfSuperstep =>
        _isIterative && _currentNumberOfEndOfSuperstepEvents == InputGate.NumberOfInputChannels;

    private bool IncrementEndOfSuperstepEventAndCheck()
    {
        if (!_isIterative)
        {
            throw new InvalidOperationException(
                "Tried to increment superstep count in a non-iterative reader.");
        }
        if (_currentNumberOfEndOfSuperstepEvents + 1 > InputGate.NumberOfInputChannels)
        {
            throw new InvalidOperationException(
                $"Received too many ({_currentNumberOfEndOfSuperstepEvents}) end of superstep events.");
        }

        return ++_currentNumberOfEndOfSuperstepEvents == InputGate.NumberOfInputChannels;
    }
}
