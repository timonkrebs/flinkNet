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
using Xunit;

namespace FlinkNet.Tests.Util;

/// <summary>Tests for <see cref="WrappingProxyUtil"/>.</summary>
public class WrappingProxyUtilTest
{
    [Fact]
    public void TestThrowsExceptionIfTooManyProxies()
    {
        var e = Assert.Throws<ArgumentException>(
            () => WrappingProxyUtil.StripProxy(
                new SelfWrappingProxy(WrappingProxyUtil.SafetyNetMaxIterations)));
        Assert.StartsWith(
            "Already stripped 128 proxies. Are there loops in the object graph?", e.Message);
    }

    [Fact]
    public void TestStripsAllProxies()
    {
        var wrappingProxy = new SelfWrappingProxy(WrappingProxyUtil.SafetyNetMaxIterations - 1);

        Assert.IsNotType<SelfWrappingProxy>(WrappingProxyUtil.StripProxy(wrappingProxy));
    }

    /// <summary>There is no Java counterpart.</summary>
    [Fact]
    public void TestNoProxy()
    {
        Assert.Null(WrappingProxyUtil.StripProxy<Wrapped>(null));
        Assert.Equal(typeof(Wrapped), WrappingProxyUtil.StripProxy(new SelfWrappingProxy(0))!.GetType());
    }

    private class Wrapped;

    /// <summary>Wraps around <see cref="Wrapped"/> a specified number of times.</summary>
    private sealed class SelfWrappingProxy(int levels) : Wrapped, IWrappingProxy<Wrapped>
    {
        private int _levels = levels;

        public Wrapped WrappedDelegate => _levels-- == 0 ? new Wrapped() : this;
    }
}
