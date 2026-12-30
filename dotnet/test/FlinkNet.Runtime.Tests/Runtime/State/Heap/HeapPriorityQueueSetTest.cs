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

namespace FlinkNet.Tests.Runtime.State.Heap;

/// <summary>Test for <see cref="HeapPriorityQueueSet{T}"/>.</summary>
public class HeapPriorityQueueSetTest : HeapPriorityQueueTest
{
    /// <summary>Not in Java: an element is found by its content, and the elements are separated by key
    /// group.</summary>
    [Fact]
    public void TestSetSemantics()
    {
        HeapPriorityQueueSet<TestElement> priorityQueue = NewPriorityQueue(1);
        var checkSet = new HashSet<TestElement>();
        InsertRandomElements(priorityQueue, checkSet, 100);

        foreach (int keyGroup in KeyGroupRange)
        {
            Assert.Equal(
                checkSet.Where(element => KeyGroupOf(element) == keyGroup).OrderBy(
                    element => element.Priority),
                priorityQueue.GetSubsetForKeyGroup(keyGroup).OrderBy(element => element.Priority));
        }
        Assert.Throws<ArgumentException>(() => priorityQueue.GetSubsetForKeyGroup(3));

        foreach (TestElement element in checkSet)
        {
            Assert.False(priorityQueue.Add(element.DeepCopy()));
            priorityQueue.Remove(element.DeepCopy());
        }
        Assert.Empty(priorityQueue);
        Assert.All(KeyGroupRange, keyGroup => Assert.Empty(priorityQueue.GetSubsetForKeyGroup(keyGroup)));
    }

    /// <summary>Not in Java: an element can be added again after it was removed.</summary>
    [Fact]
    public void TestAddAgain()
    {
        HeapPriorityQueueSet<TestElement> priorityQueue = NewPriorityQueue(1);
        var element = new TestElement(1, 1);
        Assert.True(priorityQueue.Add(element));
        Assert.False(priorityQueue.Add(element));

        priorityQueue.Clear();
        Assert.Empty(priorityQueue);
        Assert.True(priorityQueue.Add(element));

        Assert.Same(element, priorityQueue.Poll());
        Assert.Null(priorityQueue.Poll());
        Assert.True(priorityQueue.Add(element));

        Assert.True(priorityQueue.Remove(element));
        Assert.False(priorityQueue.Remove(element));
        Assert.True(priorityQueue.Add(element));
        Assert.Single(priorityQueue);
    }

    private static int KeyGroupOf(TestElement element) =>
        KeyGroupRangeAssignment.AssignToKeyGroup(element.Key, KeyGroupRange.NumberOfKeyGroups);

    protected override HeapPriorityQueueSet<TestElement> NewPriorityQueue(int initialCapacity) =>
        new(TestElementPriorityComparator, initialCapacity, KeyGroupRange, KeyGroupRange.NumberOfKeyGroups);

    protected override bool TestSetSemanticsAgainstDuplicateElements => true;
}
