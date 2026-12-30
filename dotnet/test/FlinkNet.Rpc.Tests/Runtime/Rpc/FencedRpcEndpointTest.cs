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
using FlinkNet.Runtime.Rpc.Exceptions;
using FlinkNet.Runtime.Rpc.Local;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Tests.TestUtils.Logging;
using Microsoft.Extensions.Logging;
using Xunit;

namespace FlinkNet.Tests.Runtime.Rpc;

/// <summary>Tests for the FencedRpcEndpoint.</summary>
public class FencedRpcEndpointTest(RpcServiceFixture fixture) : IClassFixture<RpcServiceFixture>
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(10);

    private readonly IRpcService _rpcService = fixture.RpcService;

    /// <summary>Tests that messages with the wrong fencing token are filtered out.</summary>
    [Fact]
    public async Task TestFencing()
    {
        Guid fencingToken = Guid.NewGuid();
        Guid wrongFencingToken = Guid.NewGuid();
        const string value = "barfoo";
        var fencedTestingEndpoint = new FencedTestingEndpoint(_rpcService, value, fencingToken);

        fencedTestingEndpoint.Start();

        IFencedTestingGateway properFencedGateway =
            await _rpcService.Connect<Guid, IFencedTestingGateway>(
                fencedTestingEndpoint.Address, fencingToken);
        IFencedTestingGateway wronglyFencedGateway =
            await _rpcService.Connect<Guid, IFencedTestingGateway>(
                fencedTestingEndpoint.Address, wrongFencingToken);

        Assert.Equal(value, await properFencedGateway.Foobar(Timeout).OrTimeout());
        Assert.Equal(fencingToken, properFencedGateway.FencingToken);

        var exception = await Assert.ThrowsAsync<FencingTokenException>(
            () => wronglyFencedGateway.Foobar(Timeout).OrTimeout());
        Assert.Contains(
            $"because the fencing token {wrongFencingToken} did not match the expected fencing token "
            + $"{fencingToken}.",
            exception.Message);
        Assert.Equal(wrongFencingToken, wronglyFencedGateway.FencingToken);

        await RpcUtils.TerminateRpcEndpoint(fencedTestingEndpoint).OrTimeout();
        Assert.True(fencedTestingEndpoint.ValidateResourceClosed());
    }

    /// <summary>Tests that all calls from an unfenced remote gateway are ignored and that one cannot obtain
    /// the fencing token from such a gateway.</summary>
    [Fact]
    public async Task TestUnfencedRemoteGateway()
    {
        await using var fencedTestingEndpoint =
            new FencedTestingEndpoint(_rpcService, "foobar", Guid.NewGuid());

        fencedTestingEndpoint.Start();

        IFencedTestingGateway unfencedGateway =
            await _rpcService.Connect<IFencedTestingGateway>(fencedTestingEndpoint.Address);

        await Assert.ThrowsAsync<UnknownMessageException>(() => unfencedGateway.Foobar(Timeout).OrTimeout());

        // we should not be able to get the fencing token of an unfenced gateway
        Assert.Throws<NotSupportedException>(() => unfencedGateway.FencingToken);
    }

    [Fact]
    public async Task AFencedEndpointCanCallItself()
    {
        Guid fencingToken = Guid.NewGuid();
        await using var endpoint = new FencedTestingEndpoint(_rpcService, "foobar", fencingToken);
        endpoint.Start();

        IFencedTestingGateway selfGateway = endpoint.GetSelfGateway<IFencedTestingGateway>();

        Assert.Equal("foobar", await selfGateway.Foobar(Timeout).OrTimeout());
        Assert.Equal(fencingToken, selfGateway.FencingToken);
        Assert.Equal(fencingToken, endpoint.FencingToken);
    }

    [Fact]
    public async Task AMessageWithoutATokenTellsWhatIsWrong()
    {
        await using var endpoint = new FencedTestingEndpoint(_rpcService, "foobar", Guid.NewGuid());
        endpoint.Start();
        IFencedTestingGateway gateway =
            await _rpcService.Connect<IFencedTestingGateway>(endpoint.Address);

        var exception = await Assert.ThrowsAsync<UnknownMessageException>(
            () => gateway.Foobar(Timeout).OrTimeout());

        Assert.Equal(
            "Ignoring message RpcInvocation(IFencedTestingGateway.Foobar(TimeSpan)) because it has no "
            + $"fencing token, but the rpc endpoint {endpoint.Address} is fenced. Connect with a fencing "
            + "token to call it.",
            exception.Message);
    }

    [Fact]
    public async Task AnUnfencedEndpointIgnoresMessagesWithAToken()
    {
        await using var endpoint = new UnfencedTestingEndpoint(_rpcService);
        endpoint.Start();
        IFencedTestingGateway gateway =
            await _rpcService.Connect<Guid, IFencedTestingGateway>(endpoint.Address, Guid.NewGuid());
        using var loggerAuditing = new LoggerAuditing(typeof(LocalRpcServer), LogLevel.Warning);

        var exception = await Assert.ThrowsAsync<UnknownMessageException>(
            () => gateway.Foobar(Timeout).OrTimeout());

        Assert.Equal(
            "Ignoring message RpcInvocation(IFencedTestingGateway.Foobar(TimeSpan)) because it has a fencing "
            + $"token, but the rpc endpoint {endpoint.Address} is not fenced.",
            exception.Message);
        Assert.Contains(
            "Ignoring message RpcInvocation(IFencedTestingGateway.Foobar(TimeSpan)) because it has a fencing "
            + $"token, but the rpc endpoint {endpoint.EndpointId} is not fenced.",
            loggerAuditing.Messages);
    }

    private interface IFencedTestingGateway : IFencedRpcGateway<Guid>
    {
        Task<string> Foobar([RpcTimeout] TimeSpan timeout);
    }

    [Fact]
    public void AFencedEndpointNeedsAToken() =>
        Assert.Throws<ArgumentNullException>(() => new StringFencedEndpoint(_rpcService, null!));

    private class StringFencedEndpoint(IRpcService rpcService, string fencingToken)
        : FencedRpcEndpoint<string>(rpcService, fencingToken);

    private class FencedTestingEndpoint(IRpcService rpcService, string value, Guid fencingToken)
        : FencedRpcEndpoint<Guid>(rpcService, fencingToken), IFencedTestingGateway
    {
        public Task<string> Foobar(TimeSpan timeout) => Task.FromResult(value);
    }

    private class UnfencedTestingEndpoint(IRpcService rpcService)
        : RpcEndpoint(rpcService), IFencedTestingGateway
    {
        public Guid FencingToken => Guid.Empty;

        public Task<string> Foobar(TimeSpan timeout) => Task.FromResult("unfenced");
    }
}
