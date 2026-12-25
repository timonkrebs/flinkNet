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

using FlinkNet.Util;

namespace FlinkNet.Runtime.Rpc;

/// <summary>Utility functions for Flink's RPC implementation.</summary>
public static class RpcUtils
{
    /// <summary>
    /// The timeout of a call that may take any time.
    ///
    /// <para>PORT NOTE: Java uses 21474835 seconds, the maximum delay of Pekko.</para>
    /// </summary>
    public static readonly TimeSpan InfTimeout = Timeout.InfiniteTimeSpan;

    /// <summary>
    /// Shuts the given <see cref="RpcEndpoint"/>s down.
    /// </summary>
    /// <param name="rpcEndpoints">to terminate</param>
    /// <returns>a task that completes when they have terminated</returns>
    public static Task TerminateRpcEndpoint(params RpcEndpoint?[] rpcEndpoints) =>
        TerminateAsyncCloseables(rpcEndpoints);

    /// <summary>
    /// Shuts the given rpc services down.
    /// </summary>
    /// <param name="rpcServices">to shut down</param>
    /// <returns>a task that completes when they have terminated</returns>
    public static Task TerminateRpcService(params IRpcService?[] rpcServices) =>
        TerminateAsyncCloseables(rpcServices);

    private static Task TerminateAsyncCloseables(IEnumerable<IAutoCloseableAsync?> closeables) =>
        Task.WhenAll(closeables.OfType<IAutoCloseableAsync>().Select(closeable => closeable.CloseAsync()));

    /// <summary>
    /// Returns the hostname onto which the given <see cref="IRpcService"/> has been bound. If the
    /// <see cref="IRpcService"/> has been started in local mode, then the hostname is <c>"localhost"</c>.
    /// </summary>
    /// <param name="rpcService">to retrieve the hostname for</param>
    /// <returns>hostname onto which the given <see cref="IRpcService"/> has been bound or localhost</returns>
    public static string GetHostname(IRpcService rpcService)
    {
        string address = rpcService.Address;
        return address.Length == 0 ? "localhost" : address;
    }
}
