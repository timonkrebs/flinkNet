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

using FlinkNet.Runtime.JobGraphs.Tasks;

namespace FlinkNet.Runtime.Operators.Coordination;

/// <summary>
/// The gateway through which an Operator can send an <see cref="IOperatorEvent"/> to its coordinator on the
/// JobManager side.
///
/// <para>This is the first step in the chain of sending Operator Events from Operator to Coordinator. Each
/// layer adds further context, so that the inner layers do not need to know about the complete context, which
/// keeps dependencies small and makes testing easier.</para>
/// <list type="bullet">
/// <item><see cref="IOperatorEventGateway"/> takes the event, enriches the event with the
/// <see cref="FlinkNet.Runtime.JobGraphs.OperatorID"/>, and forwards it to:</item>
/// <item><see cref="ITaskOperatorEventGateway"/> enriches the event with the
/// <see cref="FlinkNet.Runtime.ExecutionGraphs.ExecutionAttemptID"/> and forwards it to the
/// JobManager.</item>
/// </list>
/// </summary>
public interface IOperatorEventGateway
{
    /// <summary>Sends the given event to the coordinator.</summary>
    void SendEventToCoordinator(IOperatorEvent @event);
}
