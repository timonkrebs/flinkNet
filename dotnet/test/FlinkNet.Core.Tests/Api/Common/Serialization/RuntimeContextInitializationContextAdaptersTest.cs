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

using FlinkNet.Api.Common.Serialization;
using FlinkNet.Metrics;
using FlinkNet.Metrics.Groups;
using FlinkNet.Tests.Api.Common.Functions;
using Xunit;

namespace FlinkNet.Tests.Api.Common.Serialization;

using Adapters = RuntimeContextInitializationContextAdapters;

/// <summary>Tests for the <see cref="RuntimeContextInitializationContextAdapters"/>. Java has no test class
/// for it.</summary>
public class RuntimeContextInitializationContextAdaptersTest
{
    private readonly TestRuntimeContext _runtimeContext = new();

    [Fact]
    public void TestMetricGroupOfRuntimeContext()
    {
        IMetricGroup expected = _runtimeContext.GetMetricGroup();

        Assert.Same(expected, Adapters.DeserializationAdapter(_runtimeContext).GetMetricGroup());
        Assert.Same(expected, Adapters.SerializationAdapter(_runtimeContext).GetMetricGroup());
    }

    [Fact]
    public void TestMapMetricGroup()
    {
        var mapped = new UnregisteredMetricsGroup();
        IMetricGroup Map(IMetricGroup group)
        {
            Assert.Same(_runtimeContext.GetMetricGroup(), group);
            return mapped;
        }

        Assert.Same(mapped, Adapters.DeserializationAdapter(_runtimeContext, Map).GetMetricGroup());
        Assert.Same(mapped, Adapters.SerializationAdapter(_runtimeContext, Map).GetMetricGroup());
    }
}
