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

using System.Diagnostics;
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.State.Heap;
using FlinkNet.Streaming.Api.Operators;
using Xunit;

namespace FlinkNet.Tests.Runtime.State.Heap;

/// <summary>
/// Test for a <see cref="HeapPriorityQueue{T}"/> that stores the priorities next to its elements.
///
/// <para>Not in Java, see <see cref="INumericPriorityComparator{T}"/>.</para>
/// </summary>
public class HeapPriorityQueueNumericPriorityTest : HeapPriorityQueueTest
{
    /// <summary>Not in Java: timers are such elements, and are sorted by their time.</summary>
    [Fact]
    public void TestPriorityOfTimers()
    {
        var comparator =
            Assert.IsAssignableFrom<INumericPriorityComparator<TimerHeapInternalTimer<string, string>>>(
                PriorityComparator.ForPriorityComparableObjects<TimerHeapInternalTimer<string, string>>());
        var first = new TimerHeapInternalTimer<string, string>(long.MinValue, "key", "namespace");
        var second = new TimerHeapInternalTimer<string, string>(long.MaxValue, "key", "namespace");

        Assert.Equal(long.MinValue, comparator.GetPriority(first));
        Assert.Equal(long.MaxValue, comparator.GetPriority(second));
        Assert.True(comparator.ComparePriority(first, second) < 0);
        Assert.True(comparator.ComparePriority(second, first) > 0);
        Assert.Equal(0, comparator.ComparePriority(first, first));
    }

    /// <summary>Not in Java: other elements are compared by their own method.</summary>
    [Fact]
    public void TestOtherElements() =>
        Assert.IsNotAssignableFrom<INumericPriorityComparator<TestElement>>(TestElementPriorityComparator);

    protected override HeapPriorityQueue<TestElement> NewPriorityQueue(int initialCapacity) =>
        new(new NumericPriorityComparator(), initialCapacity);

    private sealed class NumericPriorityComparator : INumericPriorityComparator<TestElement>
    {
        public long GetPriority(TestElement element) => element.Priority;

        public int ComparePriority(TestElement left, TestElement right) =>
            throw new UnreachableException("The queue has to compare the numbers itself.");
    }
}
