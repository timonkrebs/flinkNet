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

using FlinkNet.Annotations;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.JobGraphs.Tasks;
using FlinkNet.Runtime.Operators.Coordination;
using FlinkNet.Util;

namespace FlinkNet.Streaming.Runtime.Tasks;

/// <summary>
/// An implementation of the <see cref="IOperatorEventDispatcher"/>.
///
/// <para>This class is intended for single threaded use from the stream task mailbox.</para>
/// </summary>
/// <param name="toCoordinator">Sends the events of the operators to their coordinators.</param>
[Internal]
public sealed class OperatorEventDispatcherImpl(ITaskOperatorEventGateway toCoordinator)
    : IOperatorEventDispatcher
{
    private readonly Dictionary<OperatorID, IOperatorEventHandler> _handlers = [];

    internal IReadOnlyCollection<OperatorID> RegisteredOperators => _handlers.Keys;

    /// <exception cref="FlinkException">If the operator has no handler for events.</exception>
    internal void DispatchEventToHandlers(OperatorID operatorId, IOperatorEvent @event)
    {
        if (!_handlers.TryGetValue(operatorId, out IOperatorEventHandler? handler))
        {
            throw new FlinkException($"Operator not registered for operator events: {operatorId}");
        }

        handler.HandleOperatorEvent(@event);
    }

    public void RegisterEventHandler(OperatorID @operator, IOperatorEventHandler handler)
    {
        if (!_handlers.TryAdd(@operator, handler))
        {
            throw new InvalidOperationException(
                $"already a handler registered for this operatorId: {@operator}");
        }
    }

    public IOperatorEventGateway GetOperatorEventGateway(OperatorID operatorId) =>
        new OperatorEventGatewayImpl(toCoordinator, operatorId);

    // ------------------------------------------------------------------------

    private sealed class OperatorEventGatewayImpl(
        ITaskOperatorEventGateway toCoordinator, OperatorID operatorId) : IOperatorEventGateway
    {
        public void SendEventToCoordinator(IOperatorEvent @event) =>
            toCoordinator.SendOperatorEventToCoordinator(operatorId, @event);
    }
}
