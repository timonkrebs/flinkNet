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

/// <summary><see cref="CloseableIterators"/> test.</summary>
public class CloseableIteratorTest
{
    private static readonly string[] Elements = ["element-1", "element-2"];

    [Fact]
    public void TestFlattenEmpty()
    {
        IEnumerator<string>[] iterators =
        [
            CloseableIterators.Flatten<string>(),
            CloseableIterators.Flatten(CloseableIterators.Empty<string>()),
            CloseableIterators.Flatten(CloseableIterators.Flatten<string>()),
        ];
        foreach (IEnumerator<string> iterator in iterators)
        {
            Assert.False(iterator.MoveNext());
            iterator.Dispose();
        }
    }

    [Fact]
    public void TestFlattenIteration()
    {
        IEnumerator<string> iterator = CloseableIterators.Flatten(
            CloseableIterators.OfElement(Elements[0], _ => { }),
            CloseableIterators.OfElement(Elements[1], _ => { }));

        Assert.Equal(Elements, ReadAll(iterator));
    }

    [Fact]
    public void TestFlattenErrorHandling()
    {
        var closed = new List<string>();
        IEnumerator<string> iterator = CloseableIterators.Flatten(
            CloseableIterators.OfElement(
                Elements[0],
                element =>
                {
                    closed.Add(element);
                    throw new TestException();
                }),
            CloseableIterators.OfElement(Elements[1], closed.Add));

        Assert.Throws<TestException>(iterator.Dispose);
        Assert.Equal(Elements, closed);
    }

    [Fact]
    public void TestOnlyClosesWhatIsNotConsumed()
    {
        var closed = new List<string>();
        IEnumerator<string> iterator = CloseableIterators.OfElements(closed.Add, "a", "b", "c");

        Assert.True(iterator.MoveNext());
        Assert.Equal("a", iterator.Current);
        iterator.Dispose();
        Assert.Equal(["b", "c"], closed);

        // closing it again has no effect
        iterator.Dispose();
        Assert.Equal(["b", "c"], closed);
        Assert.False(iterator.MoveNext());
    }

    [Fact]
    public void TestClosesAllElementsAfterErrors()
    {
        var closed = new List<string>();
        IEnumerator<string> iterator = CloseableIterators.FromList(
            Elements,
            element =>
            {
                closed.Add(element);
                throw new TestException();
            });

        AggregateException exception = Assert.Throws<AggregateException>(iterator.Dispose);
        Assert.Equal(2, exception.InnerExceptions.Count);
        Assert.Equal(Elements, closed);
    }

    private static List<T> ReadAll<T>(IEnumerator<T> iterator)
    {
        var elements = new List<T>();
        while (iterator.MoveNext())
        {
            elements.Add(iterator.Current);
        }
        return elements;
    }

    private sealed class TestException : Exception;
}
