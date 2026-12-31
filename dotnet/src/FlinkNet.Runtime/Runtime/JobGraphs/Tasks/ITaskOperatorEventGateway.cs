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

using FlinkNet.Runtime.Operators.Coordination;

namespace FlinkNet.Runtime.JobGraphs.Tasks;

/// <summary>
/// Gateway to send an <see cref="IOperatorEvent"/> or <see cref="ICoordinationRequest"/> from a Task to the
/// coordinator of an operator on the JobManager side.
///
/// <para>See <see cref="IOperatorEventGateway"/> for the other steps on this way.</para>
/// </summary>
public interface ITaskOperatorEventGateway
{
    /// <summary>Sends an event from the operator (identified by the given operator ID) to the operator
    /// coordinator (identified by the same ID).</summary>
    void SendOperatorEventToCoordinator(OperatorID @operator, IOperatorEvent @event);

    /// <summary>Sends a request from current operator to a specified operator coordinator which is identified
    /// by the given operator ID and return the response.</summary>
    Task<ICoordinationResponse> SendRequestToCoordinator(OperatorID @operator, ICoordinationRequest request);
}
