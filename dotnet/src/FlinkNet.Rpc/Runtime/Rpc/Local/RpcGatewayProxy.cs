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

using System.Reflection;

namespace FlinkNet.Runtime.Rpc.Local;

/// <summary>
/// The object behind a gateway. It sends the calls of the gateway's methods to the main thread of the
/// endpoint.
/// </summary>
internal class RpcGatewayProxy : DispatchProxy
{
    private Type _gatewayType = null!;
    private LocalRpcServer _server = null!;
    private object? _fencingToken;

    /// <summary>Creates a gateway to an endpoint.</summary>
    /// <param name="server">The server of the endpoint</param>
    /// <param name="fencingToken">The token that is sent with each call, or null if there is none</param>
    /// <typeparam name="TGateway">The interface of the gateway, which the endpoint implements</typeparam>
    public static TGateway Create<TGateway>(LocalRpcServer server, object? fencingToken)
        where TGateway : class, IRpcGateway
    {
        TGateway gateway = Create<TGateway, RpcGatewayProxy>();
        var proxy = (RpcGatewayProxy)(object)gateway;
        proxy._gatewayType = typeof(TGateway);
        proxy._server = server;
        proxy._fencingToken = fencingToken;
        return gateway;
    }

    public override string ToString() => $"{_gatewayType.Name}({_server.Address})";

    protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
    {
        Type type = targetMethod!.DeclaringType!;
        if (type.IsAssignableFrom(typeof(IRpcServer)))
        {
            // The address and the like
            return targetMethod.Invoke(
                _server, BindingFlags.DoNotWrapExceptions, binder: null, args, culture: null);
        }
        if (type.IsGenericType && type.GetGenericTypeDefinition() == typeof(IFencedRpcGateway<>))
        {
            return GetFencingToken();
        }
        return RpcMethod.Of(targetMethod).Send(_server, args ?? [], _fencingToken);
    }

    private object GetFencingToken()
    {
        object? token = _fencingToken == RpcMessage.OwnToken ? _server.FencingToken : _fencingToken;
        return token
            ?? throw new NotSupportedException(
                "This gateway has no fencing token. This indicates that you retrieved a fenced rpc gateway "
                + "without specifying a fencing token. Please use the method Connect of the rpc service with "
                + "a fencing token to retrieve a properly fenced rpc gateway.");
    }
}
