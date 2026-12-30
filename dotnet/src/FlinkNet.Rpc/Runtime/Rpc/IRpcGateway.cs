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

namespace FlinkNet.Runtime.Rpc;

/// <summary>
/// Rpc gateway interface which has to be implemented by Rpc gateways.
///
/// <para>A gateway is an interface with the methods of an <see cref="RpcEndpoint"/> that other parts of the
/// cluster can call. A method that returns a <see cref="Task"/> or <see cref="Task{TResult}"/> is executed
/// asynchronously, and the task has its result or its exception. A method without a result does not tell the
/// caller whether it has worked. Every other method blocks the caller until the result is there.</para>
/// </summary>
public interface IRpcGateway
{
    /// <summary>
    /// The fully qualified (RPC) address under which the associated rpc endpoint is reachable.
    /// </summary>
    string Address { get; }

    /// <summary>
    /// The fully qualified hostname under which the associated rpc endpoint is reachable.
    /// </summary>
    string Hostname { get; }
}
