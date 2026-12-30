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

using FlinkNet.Runtime.Rpc;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Util.Concurrent;
using Xunit;

namespace FlinkNet.Tests.Runtime.Rpc;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>Tests for the <see cref="RpcUtils"/> and the <see cref="RpcServiceUtils"/>.</summary>
public class RpcUtilsTest(RpcServiceFixture fixture) : IClassFixture<RpcServiceFixture>
{
    [Fact]
    public async Task EndpointsAreTerminatedTogether()
    {
        var first = new TestingRpcEndpoint(fixture.RpcService);
        var second = new TestingRpcEndpoint(fixture.RpcService);
        second.Start();

        await RpcUtils.TerminateRpcEndpoint(first, null, second).OrTimeout();

        Assert.True(first.TerminationFuture.IsCompletedSuccessfully);
        Assert.True(second.TerminationFuture.IsCompletedSuccessfully);
        await RpcUtils.TerminateRpcEndpoint().OrTimeout();
    }

    [Fact]
    public async Task ServicesAreTerminatedTogether()
    {
        IRpcSystem rpcSystem = IRpcSystem.Load();
        IRpcService first = rpcSystem.LocalServiceBuilder(new Configuration()).CreateAndStart();
        IRpcService second = rpcSystem.LocalServiceBuilder(new Configuration()).CreateAndStart();

        await RpcUtils.TerminateRpcService(first, null, second).OrTimeout();

        Assert.True(first.CloseAsync().IsCompletedSuccessfully);
        Assert.True(second.CloseAsync().IsCompletedSuccessfully);
    }

    [Fact]
    public void TheHostnameIsTheAddressOfTheService()
    {
        Assert.Equal("localhost", RpcUtils.GetHostname(new AddressOnlyService("")));
        Assert.Equal("flink.example.org", RpcUtils.GetHostname(new AddressOnlyService("flink.example.org")));
    }

    [Fact]
    public void RandomNamesAreNumbered()
    {
        string first = RpcServiceUtils.CreateRandomName("taskmanager");
        string second = RpcServiceUtils.CreateRandomName("taskmanager");

        Assert.StartsWith("taskmanager_", first);
        Assert.True(long.Parse(first["taskmanager_".Length..]) < long.Parse(second["taskmanager_".Length..]));
        Assert.Equal("taskmanager_*", RpcServiceUtils.CreateWildcardName("taskmanager"));
        Assert.Throws<ArgumentNullException>(() => RpcServiceUtils.CreateRandomName(null!));
    }

    private sealed class AddressOnlyService(string address) : IRpcService
    {
        public string Address => address;

        public int Port => throw new NotSupportedException();

        public IScheduledExecutor ScheduledExecutor => throw new NotSupportedException();

        public Task CloseAsync() => throw new NotSupportedException();

        public Task<TGateway> Connect<TGateway>(string address)
            where TGateway : class, IRpcGateway => throw new NotSupportedException();

        public Task<TGateway> Connect<TFencingToken, TGateway>(string address, TFencingToken fencingToken)
            where TFencingToken : notnull
            where TGateway : class, IFencedRpcGateway<TFencingToken> => throw new NotSupportedException();

        public TGateway GetSelfGateway<TGateway>(IRpcServer rpcServer)
            where TGateway : class, IRpcGateway => throw new NotSupportedException();

        public IRpcServer StartServer(
            RpcEndpoint rpcEndpoint, IReadOnlyDictionary<string, string> loggingContext) =>
            throw new NotSupportedException();

        public void StopServer(IRpcServer selfGateway) => throw new NotSupportedException();
    }
}
