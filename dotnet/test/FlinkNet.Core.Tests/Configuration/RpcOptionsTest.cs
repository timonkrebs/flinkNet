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

using FlinkNet.Configuration;
using Xunit;

namespace FlinkNet.Tests.Configuration;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>Tests for the <see cref="RpcOptions"/>.</summary>
public class RpcOptionsTest
{
    [Fact]
    public void TheDefaultsAreThoseOfJava()
    {
        var configuration = new Configuration();

        Assert.True(configuration.Get(RpcOptions.CaptureAskCallstack));
        Assert.Equal(TimeSpan.FromSeconds(10), configuration.Get(RpcOptions.AskTimeoutDuration));
        Assert.Equal(15, configuration.Get(RpcOptions.DispatcherThroughput));
        Assert.Equal(2.0, configuration.Get(RpcOptions.ForkJoinExecutorParallelismFactor));
        Assert.Equal(8, configuration.Get(RpcOptions.ForkJoinExecutorParallelismMin));
        Assert.Equal(64, configuration.Get(RpcOptions.ForkJoinExecutorParallelismMax));
    }

    [Theory]
    [InlineData("pekko")]
    [InlineData("akka")]
    public void TheKeysOfJavaAreAccepted(string prefix)
    {
        Configuration configuration = Configuration.FromMap(
            new Dictionary<string, string>
            {
                [prefix + ".ask.callstack"] = "false",
                [prefix + ".ask.timeout"] = "3 min",
                [prefix + ".throughput"] = "1",
                [prefix + ".fork-join-executor.parallelism-factor"] = "0.5",
                [prefix + ".fork-join-executor.parallelism-min"] = "2",
                [prefix + ".fork-join-executor.parallelism-max"] = "3",
            });

        Assert.False(configuration.Get(RpcOptions.CaptureAskCallstack));
        Assert.Equal(TimeSpan.FromMinutes(3), configuration.Get(RpcOptions.AskTimeoutDuration));
        Assert.Equal(1, configuration.Get(RpcOptions.DispatcherThroughput));
        Assert.Equal(0.5, configuration.Get(RpcOptions.ForkJoinExecutorParallelismFactor));
        Assert.Equal(2, configuration.Get(RpcOptions.ForkJoinExecutorParallelismMin));
        Assert.Equal(3, configuration.Get(RpcOptions.ForkJoinExecutorParallelismMax));
    }
}
