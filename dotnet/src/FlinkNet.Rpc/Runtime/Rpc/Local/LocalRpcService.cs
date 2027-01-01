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

using System.Text.RegularExpressions;
using FlinkNet.Configuration;
using FlinkNet.Runtime.Concurrent;
using FlinkNet.Runtime.Rpc.Exceptions;
using FlinkNet.Util.Concurrent;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Runtime.Rpc.Local;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>
/// An <see cref="IRpcService"/> whose endpoints can only be reached within this process, and only through
/// this object. The arguments and results of the calls are not copied.
///
/// <para>PORT NOTE: stands in for Java's service, which is based on the library Pekko.</para>
/// </summary>
internal sealed class LocalRpcService : IRpcService
{
    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(LocalRpcService));

    /// <summary>The names that an endpoint can have, as part of its address. They are the same as in
    /// Java.</summary>
    private static readonly Regex ValidName = new(@"^(?!\$)([A-Za-z0-9\-_.*$+:@&=,!~';]|%[0-9A-Fa-f]{2})+\z");

    private readonly object _lock = new();

    /// <summary>The endpoints that have not terminated yet, by their ids.</summary>
    private readonly Dictionary<string, LocalRpcServer> _servers = new();

    /// <summary>The endpoints that have terminated because of an error, without anyone having stopped
    /// them.</summary>
    private readonly HashSet<LocalRpcServer> _failedServers = [];

    private readonly string _addressPrefix;

    private readonly TaskCompletionSource _termination =
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    private bool _isStopped;

    /// <param name="configuration">Flink configuration</param>
    /// <param name="componentName">The name of the service. It is part of the addresses of the endpoints and
    /// of the names of the threads.</param>
    /// <param name="dispatcher">The threads that execute the calls</param>
    public LocalRpcService(Configuration configuration, string componentName, RpcDispatcher dispatcher)
    {
        _addressPrefix = $"rpc://{componentName}/";
        Timeout = configuration.Get(RpcOptions.AskTimeoutDuration);
        CaptureAskCallStack = configuration.Get(RpcOptions.CaptureAskCallstack);
        Throughput = Math.Max(1, configuration.Get(RpcOptions.DispatcherThroughput));
        Dispatcher = dispatcher;
        Timer = new TimerThread($"{componentName}-rpc-timer");
        ScheduledExecutor = new LocalScheduledExecutor(dispatcher, Timer);
    }

    /// <summary>The service cannot be reached from outside.</summary>
    public string Address => "";

    /// <summary>The service cannot be reached from outside.</summary>
    public int Port => -1;

    public IScheduledExecutor ScheduledExecutor { get; }

    /// <summary>The timeout of calls without a parameter for it.</summary>
    public TimeSpan Timeout { get; }

    /// <summary>Whether a timeout tells where the call comes from.</summary>
    public bool CaptureAskCallStack { get; }

    /// <summary>How many messages an endpoint can execute until it is another endpoint's turn.</summary>
    public int Throughput { get; }

    public RpcDispatcher Dispatcher { get; }

    public TimerThread Timer { get; }

    public string GetAddress(string endpointId) => _addressPrefix + endpointId;

    public TGateway GetSelfGateway<TGateway>(IRpcServer rpcServer)
        where TGateway : class, IRpcGateway
    {
        ArgumentNullException.ThrowIfNull(rpcServer);
        return rpcServer switch
        {
            TGateway gateway => gateway,
            LocalRpcServer { Endpoint: TGateway } server => server.GetSelfGateway<TGateway>(),
            _ => throw new InvalidCastException(
                $"RpcEndpoint does not implement the RpcGateway interface of type {typeof(TGateway)}."),
        };
    }

    public Task<TGateway> Connect<TGateway>(string address)
        where TGateway : class, IRpcGateway => ConnectInternal<TGateway>(address, fencingToken: null);

    public Task<TGateway> Connect<TFencingToken, TGateway>(string address, TFencingToken fencingToken)
        where TFencingToken : notnull
        where TGateway : class, IFencedRpcGateway<TFencingToken>
    {
        ArgumentNullException.ThrowIfNull(fencingToken);
        return ConnectInternal<TGateway>(address, fencingToken);
    }

    public IRpcServer StartServer(RpcEndpoint rpcEndpoint, IReadOnlyDictionary<string, string> loggingContext)
    {
        ArgumentNullException.ThrowIfNull(rpcEndpoint);
        ArgumentNullException.ThrowIfNull(loggingContext);
        string endpointId = rpcEndpoint.EndpointId;
        var server = new LocalRpcServer(this, rpcEndpoint, loggingContext);
        using (Synchronized.On(_lock))
        {
            CheckNotStopped();
            string? error =
                !ValidName.IsMatch(endpointId)
                    ? $"The name [{endpointId}] is invalid. It must not be empty or start with $, and can "
                        + "only contain ASCII letters, digits and these special characters: -_.*$+:@&=,!~';"
                : !_servers.TryAdd(endpointId, server) ? $"The name [{endpointId}] is not unique!"
                : null;
            if (error is not null)
            {
                throw new RpcRuntimeException(
                    $"Could not create the {nameof(LocalRpcServer)} for {endpointId}.",
                    new ArgumentException(error));
            }
        }
        Log.LogInformation(
            "Starting RPC endpoint for {Endpoint} at {Address} .", rpcEndpoint.GetType(), server.Address);
        return server;
    }

    public void StopServer(IRpcServer selfGateway)
    {
        if (selfGateway is not LocalRpcServer server)
        {
            return;
        }
        if (server.Service != this || !server.Terminate())
        {
            Log.LogDebug(
                "RPC endpoint {Address} already stopped or from different RPC service", selfGateway.Address);
            return;
        }
        using (Synchronized.On(_lock))
        {
            // Whoever stops an endpoint gets its exception
            _failedServers.Remove(server);
        }
    }

    /// <summary>
    /// Stops all endpoints, and then the service itself.
    ///
    /// <para>PORT NOTE: Java does not wait for the other endpoints if one of them fails to stop, nor for
    /// those that have already been stopped, but have not terminated yet.</para>
    /// </summary>
    /// <returns>Task which is completed once the service has stopped. If an endpoint could not be stopped, or
    /// had terminated because of an error before, it has the endpoint's exception.</returns>
    public Task CloseAsync()
    {
        LocalRpcServer[] servers;
        using (Synchronized.On(_lock))
        {
            if (_isStopped)
            {
                return _termination.Task;
            }
            Log.LogInformation("Stopping RPC service.");
            _isStopped = true;
            servers = [.. _servers.Values, .. _failedServers];
        }
        foreach (LocalRpcServer server in servers)
        {
            server.Terminate();
        }
        Task.WhenAll(servers.Select(server => server.TerminationFuture)).ContinueWith(
            Stop,
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
        return _termination.Task;

        void Stop(Task terminated)
        {
            Timer.Dispose();
            Dispatcher.Close();
            Log.LogInformation("Stopped RPC service.");
            if (terminated.IsFaulted)
            {
                _termination.SetException(terminated.Exception.InnerExceptions);
            }
            else
            {
                _termination.SetResult();
            }
        }
    }

    /// <summary>Called when an endpoint has terminated. From now on, it cannot be found any more, and its
    /// name can be used again.</summary>
    public void OnTerminated(LocalRpcServer server)
    {
        using (Synchronized.On(_lock))
        {
            _servers.Remove(server.Endpoint.EndpointId);
            if (!server.IsTerminationTriggered)
            {
                _failedServers.Add(server);
            }
        }
    }

    private Task<TGateway> ConnectInternal<TGateway>(string address, object? fencingToken)
        where TGateway : class, IRpcGateway
    {
        ArgumentNullException.ThrowIfNull(address);
        LocalRpcServer? server;
        using (Synchronized.On(_lock))
        {
            CheckNotStopped();
            server = FindServer(address);
        }
        Log.LogDebug(
            "Try to connect to remote RPC endpoint with address {Address}. Returning a {Gateway} gateway.",
            address,
            typeof(TGateway));
        if (server is null)
        {
            return Task.FromException<TGateway>(
                new RpcConnectionException($"Could not connect to rpc endpoint under address {address}."));
        }
        if (server.Endpoint is not TGateway)
        {
            return Task.FromException<TGateway>(
                new HandshakeException(
                    $"The rpc endpoint does not support the gateway {typeof(TGateway).Name}."));
        }
        return Task.FromResult(RpcGatewayProxy.Create<TGateway>(server, fencingToken));
    }

    /// <summary>Returns the endpoint with the given address. An asterisk in the address stands for any
    /// characters.</summary>
    private LocalRpcServer? FindServer(string address)
    {
        if (!address.StartsWith(_addressPrefix, StringComparison.Ordinal))
        {
            return null;
        }
        string name = address[_addressPrefix.Length..];
        if (_servers.TryGetValue(name, out LocalRpcServer? server))
        {
            return server;
        }
        if (!name.Contains('*'))
        {
            return null;
        }
        string pattern = $@"^{Regex.Escape(name).Replace(@"\*", ".*")}\z";
        return _servers.FirstOrDefault(
            entry => Regex.IsMatch(entry.Key, pattern, RegexOptions.NonBacktracking)).Value;
    }

    private void CheckNotStopped()
    {
        if (_isStopped)
        {
            throw new InvalidOperationException("RpcService is stopped");
        }
    }
}
