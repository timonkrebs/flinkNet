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

using System.Runtime.CompilerServices;
using FlinkNet.Runtime.Rpc;
using FlinkNet.Tests.TestUtils;
using Xunit;

namespace FlinkNet.Tests.Runtime.Rpc.Local;

/// <summary>Tests that ask timeouts report the call stack of the calling function.</summary>
public class TimeoutCallStackTest(RpcServiceFixture fixture) : IClassFixture<RpcServiceFixture>
{
    [Fact]
    public async Task TestTimeoutException()
    {
        await using var endpoint = new TestingRpcEndpoint(fixture.RpcService, "test_name");
        endpoint.Start();
        ITestingGateway gateway = await fixture.RpcService.Connect<ITestingGateway>(endpoint.Address);

        Task future = CallWithShortTimeout(gateway);

        var exception = await Assert.ThrowsAsync<TimeoutException>(() => future.OrTimeout());
        Assert.Contains(
            "Invocation of [RpcInvocation(ITestingGateway.CallThatTimesOut(TimeSpan))] at recipient "
            + "[rpc://flink/test_name] timed out after 00:00:00.0010000.",
            exception.Message);

        // The first method is the caller, without those of the proxy
        string callStack = exception.StackTrace!;
        Assert.StartsWith(
            $"   at {typeof(TimeoutCallStackTest).FullName}.{nameof(CallWithShortTimeout)}(", callStack);
        Assert.Contains($"{typeof(TimeoutCallStackTest).FullName}", callStack.Split('\n')[1]);
    }

    // Otherwise, a release build can leave this method out of the call stack
    [MethodImpl(MethodImplOptions.NoInlining | MethodImplOptions.NoOptimization)]
    private static Task CallWithShortTimeout(ITestingGateway gateway) =>
        gateway.CallThatTimesOut(TimeSpan.FromMilliseconds(1));

    // ------------------------------------------------------------------------
    //  testing mocks / stubs
    // ------------------------------------------------------------------------

    private interface ITestingGateway : IRpcGateway
    {
        Task CallThatTimesOut([RpcTimeout] TimeSpan timeout);
    }

    private class TestingRpcEndpoint(IRpcService rpcService, string endpointId)
        : RpcEndpoint(rpcService, endpointId), ITestingGateway
    {
        // return a future that never completes, so the call is guaranteed to time out
        public Task CallThatTimesOut(TimeSpan timeout) => new TaskCompletionSource().Task;
    }
}
