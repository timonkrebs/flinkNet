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

using FlinkNet.Core.Fs;
using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Core.Fs;

/// <summary>Tests for the <see cref="AutoCloseableRegistry"/>. PORT NOTE: Java does not run its tests for all
/// registries with this one.</summary>
public class AutoCloseableRegistryTest : AbstractAutoCloseableRegistryTest<IDisposable>
{
    protected override AbstractAutoCloseableRegistry<IDisposable> CreateRegistry() =>
        new AutoCloseableRegistry();

    protected override IDisposable Wrap(IDisposable closeable) => closeable;

    protected override void CreateAndRegisterStream(
        AbstractAutoCloseableRegistry<IDisposable> registry, StreamCounter unclosedStreams) =>
        registry.RegisterCloseable(new TestStream(unclosedStreams));

    [Fact]
    public void TestReverseOrderOfClosing() =>
        Assert.Equal([1, 2, 3], CloseThree(new AutoCloseableRegistry()));

    /// <summary>There is no Java counterpart.</summary>
    [Fact]
    public void TestOrderOfRegistration() =>
        Assert.Equal([3, 2, 1], CloseThree(new AutoCloseableRegistry(reverse: false)));

    /// <summary>PORT NOTE: in Java, the first exception contains the others.</summary>
    [Fact]
    public void TestSuppressedExceptions()
    {
        var autoCloseableRegistry = new AutoCloseableRegistry();
        var last = new TestCloseable();
        autoCloseableRegistry.RegisterCloseable(last);
        autoCloseableRegistry.RegisterCloseable(new TestCloseable(() => throw new OutOfMemoryException("3")));
        autoCloseableRegistry.RegisterCloseable(new TestCloseable(() => throw new Exception("2")));
        autoCloseableRegistry.RegisterCloseable(new TestCloseable(() => throw new Exception("1")));

        var e = Assert.Throws<AggregateException>(autoCloseableRegistry.Dispose);

        Assert.Equal(["1", "2", "3"], e.InnerExceptions.Select(inner => inner.Message));
        Assert.Equal(1, last.CallsToClose);
        // there is nothing left to close
        autoCloseableRegistry.Dispose();
    }

    private static List<int> CloseThree(AutoCloseableRegistry autoCloseableRegistry)
    {
        var closeOrder = new List<int>();
        autoCloseableRegistry.RegisterCloseable(new TestCloseable(() => closeOrder.Add(3)));
        autoCloseableRegistry.RegisterCloseable(new TestCloseable(() => closeOrder.Add(2)));
        autoCloseableRegistry.RegisterCloseable(new TestCloseable(() => closeOrder.Add(1)));

        autoCloseableRegistry.Dispose();

        return closeOrder;
    }
}
