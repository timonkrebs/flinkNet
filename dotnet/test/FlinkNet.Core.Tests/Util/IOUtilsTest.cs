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

/// <summary>Tests for the <see cref="IOUtils"/>. PORT NOTE: those of Java are for methods that .NET
/// provides.</summary>
public class IOUtilsTest
{
    [Fact]
    public void TestCloseAll()
    {
        var closed = new List<int>();

        IOUtils.CloseAll([]);
        IOUtils.CloseAll(
            [null, new TestCloseable(() => closed.Add(1)), new TestCloseable(() => closed.Add(2))]);

        Assert.Equal([1, 2], closed);
    }

    /// <summary>A single exception keeps its type and its stack trace.</summary>
    [Fact]
    public void TestCloseAllWithOneException()
    {
        var closed = new List<int>();

        var e = Assert.Throws<IOException>(
            () => IOUtils.CloseAll([new TestCloseable(Fail), new TestCloseable(() => closed.Add(2))]));

        Assert.Equal("message", e.Message);
        Assert.Contains(nameof(Fail), e.StackTrace);
        Assert.Equal([2], closed);

        static void Fail() => throw new IOException("message");
    }

    [Fact]
    public void TestCloseAllWithSeveralExceptions()
    {
        var first = new IOException("first");
        var second = new InvalidOperationException("second");

        var e = Assert.Throws<AggregateException>(() => IOUtils.CloseAll(
        [
            new TestCloseable(() => throw first), new TestCloseable(() => { }),
            new TestCloseable(() => throw second),
        ]));

        Assert.Equal([first, second], e.InnerExceptions);
        Assert.Contains("(first) (second)", e.Message);
    }

    [Fact]
    public void TestRunAfterFailure()
    {
        var failure = new IOException("failure");
        var first = new InvalidOperationException("first");
        var second = new InvalidOperationException("second");
        int runs = 0;

        Assert.Same(failure, IOUtils.RunAfterFailure(failure, () => runs++, () => runs++));

        var oneMore = Assert.IsType<AggregateException>(
            IOUtils.RunAfterFailure(failure, () => throw first, () => runs++));
        Assert.Equal([failure, first], oneMore.InnerExceptions);

        var twoMore = Assert.IsType<AggregateException>(
            IOUtils.RunAfterFailure(failure, () => throw first, () => runs++, () => throw second));
        Assert.Equal([failure, first, second], twoMore.InnerExceptions);
        Assert.Equal(4, runs);
    }

    [Fact]
    public void TestCloseQuietly()
    {
        var closed = new List<int>();

        IOUtils.CloseQuietly(null);
        IOUtils.CloseQuietly(new TestCloseable(() => throw new InvalidOperationException()));
        IOUtils.CloseAllQuietly(
        [
            new TestCloseable(() => closed.Add(1)), null,
            new TestCloseable(() => throw new InvalidOperationException()),
            new TestCloseable(() => closed.Add(2)),
        ]);

        Assert.Equal([1, 2], closed);
    }

    private sealed class TestCloseable(Action close) : IDisposable
    {
        public void Dispose() => close();
    }
}
