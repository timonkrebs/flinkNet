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
using FlinkNet.Runtime.Operators.Coordination;
using FlinkNet.Util;

namespace FlinkNet.Runtime.JobGraphs.Tasks;

/// <summary>
/// An task that is coordinated, i.e. contains operators coordinated by an <c>OperatorCoordinator</c>.
///
/// <para>PORT NOTE: Java's events are serialized, since the coordinator is in another process. The port
/// passes them on as they are until it has connections to other processes.</para>
/// </summary>
[Internal]
public interface ICoordinatedTask
{
    /// <exception cref="FlinkException">If the operator does not take the event.</exception>
    void DispatchOperatorEvent(OperatorID @operator, IOperatorEvent @event);
}
