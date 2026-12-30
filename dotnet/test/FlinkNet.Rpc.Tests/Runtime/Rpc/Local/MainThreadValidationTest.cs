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
using Xunit;

namespace FlinkNet.Tests.Runtime.Rpc.Local;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>Tests that the rpc service runs all RPCs in the endpoint's main thread.</summary>
public class MainThreadValidationTest(RpcServiceFixture fixture) : IClassFixture<RpcServiceFixture>
{
    [Fact]
    public async Task FailIfNotInMainThread()
    {
        await using var testEndpoint = new TestEndpoint(fixture.RpcService);
        testEndpoint.Start();

        // this works, because it is executed as an RPC call
        await testEndpoint.GetSelfGateway<ITestGateway>().SomeConcurrencyCriticalFunction().OrTimeout();

        // this fails, because it is executed directly
        var exception = Assert.Throws<InvalidOperationException>(testEndpoint.ValidateRunsInMainThread);
        // The thread of the endpoint may not quite have finished yet
        Assert.Matches(
            "^Violation of main thread constraint detected: expected <(null|flink-rpc-[0-9]+ #[0-9]+)> "
            + "but running in <.+>\\.$",
            exception.Message);
        Assert.Throws<InvalidOperationException>(() => testEndpoint.IsRunningNow);
    }

    [Fact]
    public async Task EndpointsThatShareAThreadAreStillSeparate()
    {
        await using IRpcService rpcService = IRpcSystem.Load().LocalServiceBuilder(new Configuration())
            .WithExecutorConfiguration(new IRpcSystem.ForkJoinExecutorConfiguration(1, 1, 1))
            .CreateAndStart();
        var endpoint = new TestingRpcEndpoint(rpcService);
        var other = new TestingRpcEndpoint(rpcService);
        endpoint.Start();
        other.Start();

        Thread thread = await endpoint.Call(() => Thread.CurrentThread).OrTimeout();
        Thread sameThread = await other.Call(
            () =>
            {
                other.ValidateRunsInMainThread();
                Assert.Throws<InvalidOperationException>(endpoint.ValidateRunsInMainThread);
                return Thread.CurrentThread;
            }).OrTimeout();

        Assert.Same(thread, sameThread);
    }

    // ------------------------------------------------------------------------
    //  test RPC endpoint
    // ------------------------------------------------------------------------

    private interface ITestGateway : IRpcGateway
    {
        Task SomeConcurrencyCriticalFunction();
    }

    private class TestEndpoint(IRpcService rpcService) : RpcEndpoint(rpcService), ITestGateway
    {
        public bool IsRunningNow => IsRunning;

        public Task SomeConcurrencyCriticalFunction()
        {
            ValidateRunsInMainThread();
            MainThreadExecutor.AssertRunningInMainThread();
            return Task.CompletedTask;
        }
    }
}
