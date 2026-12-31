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

using FlinkNet.Runtime.State.Heap;
using Xunit;

namespace FlinkNet.Tests.Runtime.State.Heap;

/// <summary>Test for <see cref="HeapPriorityQueue{T}"/>.</summary>
public class HeapPriorityQueueTest : InternalPriorityQueueTestBase
{
    [Fact]
    public void TestClear()
    {
        HeapPriorityQueue<TestElement> priorityQueueSet = NewPriorityQueue(1);

        const int count = 10;
        InsertRandomElements(priorityQueueSet, [], count);
        Assert.Equal(count, priorityQueueSet.Count);
        priorityQueueSet.Clear();
        Assert.Empty(priorityQueueSet);
        Assert.Null(priorityQueueSet.Peek());

        // Not in Java: the queue can be used again
        InsertRandomElements(priorityQueueSet, [], count);
        Assert.Equal(count, priorityQueueSet.Count);
    }

    [Fact]
    public void TestToArray()
    {
        const int testSize = 10;
        var checkSet = new HashSet<TestElement>(testSize);
        HeapPriorityQueue<TestElement> timerPriorityQueue = NewPriorityQueue(1);
        Assert.Empty(timerPriorityQueue.ToArray());

        InsertRandomElements(timerPriorityQueue, checkSet, testSize);
        TestElement[] toArray = timerPriorityQueue.ToArray();
        Assert.Equal(testSize, toArray.Length);
        Assert.All(toArray, element => Assert.True(checkSet.Remove(element)));
    }

    /// <summary>Not in Java: the queue can be used after the priority of an element has changed.</summary>
    [Theory]
    [InlineData(20)]
    [InlineData(21)]
    public void TestAdjustModifiedElement(int count)
    {
        var random = new Random(42);
        HeapPriorityQueue<TestElement> priorityQueue = NewPriorityQueue(1);
        TestElement[] elements = Enumerable.Range(0, count).Select(
            i => new TestElement(i, random.Next(100))).ToArray();
        // two of the elements are not in the queue, and must not change anything
        priorityQueue.AddAll(elements[2..]);

        for (int i = 0; i < 1_000; i++)
        {
            TestElement element = elements[random.Next(elements.Length)];
            element.Priority = random.Next(100);
            if (element.InternalIndex != IHeapPriorityQueueElement.NotContained)
            {
                priorityQueue.AdjustModifiedElement(element);
            }
            Assert.Equal(elements[2..].Min(e => e.Priority), priorityQueue.Peek()!.Priority);

            // each element has at least the priority of its two successors
            TestElement[] heap = priorityQueue.ToArray();
            Assert.All(
                Enumerable.Range(1, heap.Length - 1),
                index => Assert.InRange(heap[index].Priority, heap[(index - 1) / 2].Priority, 100));
        }
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestAdjustElementOfAnotherQueue()
    {
        HeapPriorityQueue<TestElement> priorityQueue = NewPriorityQueue(1);
        HeapPriorityQueue<TestElement> otherQueue = NewPriorityQueue(1);
        var element = new TestElement(1, 5);
        var otherElement = new TestElement(2, 6);
        priorityQueue.Add(element);
        otherQueue.Add(otherElement);

        priorityQueue.AdjustModifiedElement(otherElement);

        Assert.Same(element, Assert.Single(priorityQueue.ToArray()));
        Assert.Same(otherElement, Assert.Single(otherQueue.ToArray()));
    }

    protected override HeapPriorityQueue<TestElement> NewPriorityQueue(int initialCapacity) =>
        new(TestElementPriorityComparator, initialCapacity);

    protected override bool TestSetSemanticsAgainstDuplicateElements => false;
}
