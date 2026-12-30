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
using System.Runtime.CompilerServices;
using FlinkNet.Runtime.Rpc.Exceptions;

namespace FlinkNet.Runtime.Rpc.Local;

/// <summary>A method of an <see cref="IRpcGateway"/>.</summary>
internal abstract class RpcMethod
{
    private static readonly ConditionalWeakTable<MethodInfo, RpcMethod> Methods = new();

    private readonly MethodInfo _method;
    private readonly int _timeoutParameter;

    private RpcMethod(MethodInfo method)
    {
        _method = method;
        _timeoutParameter = Array.FindIndex(
            method.GetParameters(), parameter => parameter.IsDefined(typeof(RpcTimeoutAttribute)));
    }

    /// <summary>Whether the method returns a task, instead of the result itself.</summary>
    public virtual bool IsAsynchronous => false;

    public static RpcMethod Of(MethodInfo method) => Methods.GetValue(method, Create);

    /// <summary>Sends a call of this method to an endpoint.</summary>
    /// <param name="server">The server of the endpoint</param>
    /// <param name="arguments">The arguments of the call</param>
    /// <param name="fencingToken">The token of the gateway</param>
    /// <returns>What the method of the gateway returns</returns>
    public abstract object? Send(LocalRpcServer server, object?[] arguments, object? fencingToken);

    /// <summary>Calls the method of the endpoint, and passes on its exceptions as they are.</summary>
    public object? Invoke(RpcEndpoint endpoint, object?[] arguments) =>
        _method.Invoke(endpoint, BindingFlags.DoNotWrapExceptions, binder: null, arguments, culture: null);

    /// <summary>The name of the method and the types of its parameters.</summary>
    public override string ToString() =>
        $"{_method.DeclaringType?.Name}.{_method.Name}"
        + $"({string.Join(", ", _method.GetParameters().Select(parameter => parameter.ParameterType.Name))})";

    private static RpcMethod Create(MethodInfo method)
    {
        Type result = method.ReturnType;
        Type? genericType = result.IsGenericType ? result.GetGenericTypeDefinition() : null;
        if (result == typeof(ValueTask) || genericType == typeof(ValueTask<>))
        {
            throw new NotSupportedException(
                $"The method {method} of an rpc gateway cannot return a {nameof(ValueTask)}. Return a "
                + $"{nameof(Task)} instead.");
        }
        foreach (ParameterInfo parameter in method.GetParameters())
        {
            if (parameter.ParameterType.IsByRef)
            {
                throw new NotSupportedException(
                    $"The method {method} of an rpc gateway cannot have ref, out or in parameters.");
            }
            if (parameter.IsDefined(typeof(RpcTimeoutAttribute))
                && parameter.ParameterType != typeof(TimeSpan))
            {
                throw new NotSupportedException(
                    $"The rpc timeout parameter must be of type {typeof(TimeSpan)}. The type "
                    + $"{parameter.ParameterType} is not supported.");
            }
        }

        if (result == typeof(void))
        {
            return new OneWayMethod(method);
        }
        Type type = result == typeof(Task) ? typeof(AsyncMethod<object?>)
            : genericType == typeof(Task<>)
                ? typeof(AsyncMethod<>).MakeGenericType(result.GenericTypeArguments)
            : typeof(BlockingMethod<>).MakeGenericType(result);
        return (RpcMethod)Activator.CreateInstance(type, method)!;
    }

    private TimeSpan GetTimeout(LocalRpcServer server, object?[] arguments) =>
        _timeoutParameter < 0 ? server.DefaultTimeout : (TimeSpan)arguments[_timeoutParameter]!;

    /// <summary>A method that does not tell the caller whether it has worked.</summary>
    private sealed class OneWayMethod(MethodInfo method) : RpcMethod(method)
    {
        public override object? Send(LocalRpcServer server, object?[] arguments, object? fencingToken)
        {
            server.Send(new OneWayInvocation(this, arguments) { FencingToken = fencingToken });
            return null;
        }
    }

    /// <summary>A method that returns a <see cref="Task"/>.</summary>
    /// <typeparam name="T">The type of the task's result, or <see cref="object"/> if it has none</typeparam>
    private sealed class AsyncMethod<T>(MethodInfo method) : RpcMethod(method)
    {
        public override bool IsAsynchronous => true;

        public override object Send(LocalRpcServer server, object?[] arguments, object? fencingToken) =>
            server.Ask(
                new RpcInvocation<T>(this, arguments) { FencingToken = fencingToken },
                GetTimeout(server, arguments));
    }

    /// <summary>A method that blocks the caller until the result is there.</summary>
    private sealed class BlockingMethod<T>(MethodInfo method) : RpcMethod(method)
    {
        public override object? Send(LocalRpcServer server, object?[] arguments, object? fencingToken)
        {
            Task<T> answer = server.Ask(
                new RpcInvocation<T>(this, arguments) { FencingToken = fencingToken },
                GetTimeout(server, arguments));
            try
            {
                return answer.GetAwaiter().GetResult();
            }
            catch (Exception e)
            {
                throw new RpcException("Failure while obtaining synchronous RPC result.", e);
            }
        }
    }
}
