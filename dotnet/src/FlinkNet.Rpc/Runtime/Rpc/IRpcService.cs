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

using FlinkNet.Runtime.Rpc.Exceptions;
using FlinkNet.Util;
using FlinkNet.Util.Concurrent;

namespace FlinkNet.Runtime.Rpc;

/// <summary>
/// Interface for rpc services. An rpc service is used to start and connect to a <see cref="RpcEndpoint"/>.
/// Connecting to a rpc server will return a <see cref="IRpcGateway"/> which can be used to call remote
/// procedures.
/// </summary>
public interface IRpcService : IAutoCloseableAsync
{
    /// <summary>
    /// The hostname or host address under which the rpc service can be reached. If the rpc service cannot be
    /// contacted remotely, then it is an empty string.
    /// </summary>
    string Address { get; }

    /// <summary>
    /// The port under which the rpc service is reachable. If the rpc service cannot be contacted remotely,
    /// then it is -1.
    /// </summary>
    int Port { get; }

    /// <summary>
    /// Returns a self gateway of the specified type which can be used to issue asynchronous calls against the
    /// RpcEndpoint.
    ///
    /// <para>IMPORTANT: The self gateway type must be implemented by the RpcEndpoint. Otherwise the method
    /// will fail.</para>
    /// </summary>
    /// <param name="rpcServer">the rpc server of the endpoint</param>
    /// <typeparam name="TGateway">type of the self gateway to create</typeparam>
    /// <returns>Self gateway of the specified type which can be used to issue asynchronous rpcs</returns>
    /// <exception cref="InvalidCastException">if the endpoint does not implement the type</exception>
    TGateway GetSelfGateway<TGateway>(IRpcServer rpcServer)
        where TGateway : class, IRpcGateway;

    /// <summary>
    /// Connect to a remote rpc server under the provided address. Returns a rpc gateway which can be used to
    /// communicate with the rpc server. If the connection failed, then the returned task is failed with a
    /// <see cref="RpcConnectionException"/>.
    /// </summary>
    /// <param name="address">Address of the remote rpc server</param>
    /// <typeparam name="TGateway">Type of the rpc gateway to return</typeparam>
    /// <returns>Task containing the rpc gateway or a <see cref="RpcConnectionException"/> if the connection
    /// attempt failed</returns>
    Task<TGateway> Connect<TGateway>(string address)
        where TGateway : class, IRpcGateway;

    /// <summary>
    /// Connect to a remote fenced rpc server under the provided address. Returns a fenced rpc gateway which
    /// can be used to communicate with the rpc server. If the connection failed, then the returned task is
    /// failed with a <see cref="RpcConnectionException"/>.
    /// </summary>
    /// <param name="address">Address of the remote rpc server</param>
    /// <param name="fencingToken">Fencing token to be used when communicating with the server</param>
    /// <typeparam name="TFencingToken">Type of the fencing token</typeparam>
    /// <typeparam name="TGateway">Type of the rpc gateway to return</typeparam>
    /// <returns>Task containing the fenced rpc gateway or a <see cref="RpcConnectionException"/> if the
    /// connection attempt failed</returns>
    Task<TGateway> Connect<TFencingToken, TGateway>(string address, TFencingToken fencingToken)
        where TFencingToken : notnull
        where TGateway : class, IFencedRpcGateway<TFencingToken>;

    /// <summary>
    /// Start a rpc server which forwards the remote procedure calls to the provided rpc endpoint.
    /// </summary>
    /// <param name="rpcEndpoint">Rpc protocol to dispatch the rpcs to</param>
    /// <param name="loggingContext">attributes that are added to the messages which the endpoint logs</param>
    /// <returns>Self gateway to dispatch remote procedure calls to oneself</returns>
    IRpcServer StartServer(RpcEndpoint rpcEndpoint, IReadOnlyDictionary<string, string> loggingContext);

    /// <summary>
    /// Stop the underlying rpc server of the provided self gateway.
    /// </summary>
    /// <param name="selfGateway">Self gateway describing the underlying rpc server</param>
    void StopServer(IRpcServer selfGateway);

    /// <summary>
    /// A scheduled executor of the RPC service. This executor can be used to schedule tasks to be executed in
    /// the future.
    ///
    /// <para><b>IMPORTANT:</b> This executor does not isolate the method invocations against any concurrent
    /// invocations and is therefore not suitable to run actions that modify state of an
    /// <see cref="RpcEndpoint"/>. For such operations, one needs to use the main thread executor of that
    /// <see cref="RpcEndpoint"/>.</para>
    /// </summary>
    IScheduledExecutor ScheduledExecutor { get; }
}
