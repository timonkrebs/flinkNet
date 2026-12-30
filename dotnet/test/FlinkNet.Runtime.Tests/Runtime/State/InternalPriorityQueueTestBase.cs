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

using FlinkNet.Runtime.State;
using FlinkNet.Runtime.State.Heap;
using Xunit;

namespace FlinkNet.Tests.Runtime.State;

/// <summary>Testbase for implementations of <see cref="IInternalPriorityQueue{T}"/>.</summary>
public abstract class InternalPriorityQueueTestBase
{
    protected static readonly KeyGroupRange KeyGroupRange = new(0, 2);

    protected static readonly IPriorityComparator<TestElement> TestElementPriorityComparator =
        PriorityComparator.ForPriorityComparableObjects<TestElement>();

    private protected static void InsertRandomElements(
        IInternalPriorityQueue<TestElement> priorityQueue, HashSet<TestElement> checkSet, int count)
    {
        Random localRandom = Random.Shared;
        int numUniqueKeys = Math.Max(count / 4, 64);
        long? duplicatePriority = null;
        bool checkEndSizes = priorityQueue.IsEmpty;

        for (int i = 0; i < count; ++i)
        {
            TestElement element;
            do
            {
                element = new TestElement(
                    localRandom.Next(numUniqueKeys),
                    duplicatePriority ?? localRandom.NextInt64(long.MinValue, long.MaxValue));
                duplicatePriority = null;
            }
            while (!checkSet.Add(element));

            if (localRandom.Next(10) == 0)
            {
                duplicatePriority = element.Priority;
            }

            bool headChangedIndicated = priorityQueue.Add(element);
            if (element.Equals(priorityQueue.Peek()))
            {
                Assert.True(headChangedIndicated);
            }
        }

        if (checkEndSizes)
        {
            Assert.Equal(count, priorityQueue.Count);
        }
    }

    [Fact]
    public void TestPeekPollOrder()
    {
        const int testSize = 1000;
        IInternalPriorityQueue<TestElement> priorityQueue = NewPriorityQueue(initialCapacity: 4);
        var checkSet = new HashSet<TestElement>(testSize);
        InsertRandomElements(priorityQueue, checkSet, testSize);

        long lastPriorityValue = long.MinValue;
        int lastSize = priorityQueue.Count;
        Assert.Equal(testSize, lastSize);
        while (priorityQueue.Peek() is { } testElement)
        {
            Assert.False(priorityQueue.IsEmpty);
            Assert.Equal(lastSize, priorityQueue.Count);
            Assert.Equal(testElement, priorityQueue.Poll());
            Assert.True(checkSet.Remove(testElement));
            Assert.True(testElement.Priority >= lastPriorityValue);
            lastPriorityValue = testElement.Priority;
            --lastSize;
        }

        Assert.True(priorityQueue.IsEmpty);
        Assert.Equal(0, priorityQueue.Count);
        Assert.Empty(checkSet);
    }

    [Fact]
    public void TestRemoveInsertMixKeepsOrder()
    {
        IInternalPriorityQueue<TestElement> priorityQueue = NewPriorityQueue(3);
        Random random = Random.Shared;
        const int testSize = 300;
        const int addCounterMax = testSize / 4;
        int iterationsTillNextAdds = random.Next(addCounterMax);
        var checkSet = new HashSet<TestElement>(testSize);
        InsertRandomElements(priorityQueue, checkSet, testSize);

        // check that the whole set is still in order
        while (checkSet.Count > 0)
        {
            TestElement element = checkSet.First();
            checkSet.Remove(element);

            bool removesHead = element.Equals(priorityQueue.Peek());
            if (removesHead)
            {
                Assert.True(priorityQueue.Remove(element));
            }
            else
            {
                priorityQueue.Remove(element);
            }

            // test some bulk polling from time to time
            long currentPriorityWatermark = removesHead ? element.Priority : long.MinValue;
            while (priorityQueue.Poll() is { } polledElement)
            {
                Assert.True(polledElement.Priority >= currentPriorityWatermark);
                currentPriorityWatermark = polledElement.Priority;
                if (--iterationsTillNextAdds == 0)
                {
                    // some random adds
                    iterationsTillNextAdds = random.Next(addCounterMax);
                    InsertRandomElements(priorityQueue, [.. checkSet], 1 + random.Next(3));
                    currentPriorityWatermark = priorityQueue.Peek()!.Priority;
                }
            }

            Assert.True(priorityQueue.IsEmpty);
            priorityQueue.AddAll(checkSet);
        }
    }

    [Fact]
    public void TestPoll()
    {
        IInternalPriorityQueue<TestElement> priorityQueue = NewPriorityQueue(3);
        Assert.Null(priorityQueue.Poll());

        const int testSize = 345;
        var checkSet = new HashSet<TestElement>(testSize);
        InsertRandomElements(priorityQueue, checkSet, testSize);

        long lastPriorityValue = long.MinValue;
        while (!priorityQueue.IsEmpty)
        {
            TestElement? removed = priorityQueue.Poll();
            Assert.NotNull(removed);
            Assert.True(checkSet.Remove(removed));
            Assert.True(removed.Priority >= lastPriorityValue);
            lastPriorityValue = removed.Priority;
        }

        Assert.Empty(checkSet);
        Assert.Null(priorityQueue.Poll());
    }

    [Fact]
    public void TestIsEmpty()
    {
        IInternalPriorityQueue<TestElement> priorityQueue = NewPriorityQueue(1);
        Assert.True(priorityQueue.IsEmpty);

        Assert.True(priorityQueue.Add(new TestElement(4711, 42)));
        Assert.False(priorityQueue.IsEmpty);

        priorityQueue.Poll();
        Assert.True(priorityQueue.IsEmpty);
    }

    [Fact]
    public void TestBulkAddRestoredElements()
    {
        const int testSize = 10;
        var elementSet = new HashSet<TestElement>(testSize);
        for (int i = 0; i < testSize; ++i)
        {
            elementSet.Add(new TestElement(i, i));
        }
        List<TestElement> twoTimesElementSet =
            elementSet.SelectMany(element => new[] { element.DeepCopy(), element.DeepCopy() }).ToList();

        IInternalPriorityQueue<TestElement> priorityQueue = NewPriorityQueue(1);
        priorityQueue.AddAll(twoTimesElementSet);
        priorityQueue.AddAll(elementSet);
        priorityQueue.AddAll(null);

        int expectedSize = TestSetSemanticsAgainstDuplicateElements ? elementSet.Count : 3 * elementSet.Count;
        Assert.Equal(expectedSize, priorityQueue.Count);
        foreach (TestElement element in priorityQueue)
        {
            if (TestSetSemanticsAgainstDuplicateElements)
            {
                Assert.True(elementSet.Remove(element));
            }
            else
            {
                Assert.Contains(element, elementSet);
            }
        }
        if (TestSetSemanticsAgainstDuplicateElements)
        {
            Assert.Empty(elementSet);
        }
    }

    [Fact]
    public void TestIterator()
    {
        IInternalPriorityQueue<TestElement> priorityQueue = NewPriorityQueue(1);

        // test empty iterator
        using (IEnumerator<TestElement> iterator = priorityQueue.GetEnumerator())
        {
            Assert.False(iterator.MoveNext());
        }

        // iterate some data
        const int testSize = 10;
        var checkSet = new HashSet<TestElement>(testSize);
        InsertRandomElements(priorityQueue, checkSet, testSize);
        foreach (TestElement element in priorityQueue)
        {
            Assert.True(checkSet.Remove(element));
        }
        Assert.Empty(checkSet);
    }

    [Fact]
    public void TestAdd()
    {
        IInternalPriorityQueue<TestElement> priorityQueue = NewPriorityQueue(1);
        var later = new TestElement(4711, 42);
        var earlier = new TestElement(815, 23);

        Assert.True(priorityQueue.Add(later));
        if (TestSetSemanticsAgainstDuplicateElements)
        {
            priorityQueue.Add(later.DeepCopy());
        }
        Assert.Equal(1, priorityQueue.Count);
        Assert.True(priorityQueue.Add(earlier));
        Assert.Equal(2, priorityQueue.Count);
        Assert.Equal(earlier, priorityQueue.Poll());
        Assert.Equal(1, priorityQueue.Count);
        Assert.Equal(later, priorityQueue.Poll());
        Assert.Equal(0, priorityQueue.Count);
    }

    [Fact]
    public void TestRemove()
    {
        IInternalPriorityQueue<TestElement> priorityQueue = NewPriorityQueue(1);
        var testElement = new TestElement(4711, 42);

        if (TestSetSemanticsAgainstDuplicateElements)
        {
            Assert.False(priorityQueue.Remove(testElement));
        }
        Assert.True(priorityQueue.Add(testElement));
        Assert.True(priorityQueue.Remove(testElement));
        if (TestSetSemanticsAgainstDuplicateElements)
        {
            Assert.False(priorityQueue.Remove(testElement));
        }
        Assert.True(priorityQueue.IsEmpty);
    }

    protected abstract IInternalPriorityQueue<TestElement> NewPriorityQueue(int initialCapacity);

    protected abstract bool TestSetSemanticsAgainstDuplicateElements { get; }

    /// <summary>Payload for usage in the test.</summary>
    public sealed class TestElement(long key, long priority)
        : IHeapPriorityQueueElement, IKeyed<long>, IPriorityComparable<TestElement>
    {
        public long Key { get; } = key;

        public long Priority { get; set; } = priority;

        public int InternalIndex { get; set; } = IHeapPriorityQueueElement.NotContained;

        public int ComparePriorityTo(TestElement other) => Priority.CompareTo(other.Priority);

        public override bool Equals(object? o) =>
            o is TestElement that && Key == that.Key && Priority == that.Priority;

        public override int GetHashCode() => HashCode.Combine(Key, Priority);

        public TestElement DeepCopy() => new(Key, Priority);

        public override string ToString() => $"TestElement{{key={Key}, priority={Priority}}}";
    }
}
