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

namespace FlinkNet.Runtime.State.Heap;

/// <summary>
/// Basic heap-based priority queue for <see cref="IHeapPriorityQueueElement"/> objects. This heap supports
/// fast deletes because it manages position indexes of the contained
/// <see cref="IHeapPriorityQueueElement"/>s. The heap implementation is a simple binary tree stored inside an
/// array. Element indexes in the heap array start at 1 instead of 0 to make array index computations a bit
/// simpler in the hot methods. Object identification of remove is based on object identity and not on equals.
/// We use the managed index from <see cref="IHeapPriorityQueueElement"/> to find an element in the queue
/// array to support fast deletes.
///
/// <para>Possible future improvements:</para>
///
/// <list type="bullet">
/// <item><description>We could also implement shrinking for the heap.</description></item>
/// </list>
/// </summary>
/// <param name="elementPriorityComparator">comparator for the priority of contained elements.</param>
/// <param name="minimumCapacity">the minimum and initial capacity of this priority queue.</param>
/// <typeparam name="T">type of the contained elements.</typeparam>
public class HeapPriorityQueue<T>(IPriorityComparator<T> elementPriorityComparator, int minimumCapacity)
    : AbstractHeapPriorityQueue<T>(minimumCapacity)
    where T : class, IHeapPriorityQueueElement
{
    /// <summary>The index of the head element in the array that represents the heap.</summary>
    private const int QueueHeadIndex = 1;

    /// <summary>Returns the priorities that are stored in the heap, or null if they aren't numbers.</summary>
    private readonly INumericPriorityComparator<T>? _numericPriorityComparator =
        elementPriorityComparator as INumericPriorityComparator<T>;

    /// <summary>Puts an element to its new place after its priority has changed.</summary>
    public void AdjustModifiedElement(T element)
    {
        int elementIndex = element.InternalIndex;
        if (element == _queue[elementIndex].Element)
        {
            _queue[elementIndex] = NewEntry(element);
            AdjustElementAtIndex(element, elementIndex);
        }
    }

    protected override int HeadElementIndex => QueueHeadIndex;

    protected override void AddInternal(T toAdd)
    {
        int newSize = IncreaseSizeByOne();
        MoveElementToIdx(NewEntry(toAdd), newSize);
        SiftUp(newSize);
    }

    protected override T RemoveInternal(int elementIndex)
    {
        HeapEntry[] heap = _queue;
        T removedValue = heap[elementIndex].Element!;
        Debug.Assert(removedValue.InternalIndex == elementIndex, "The element is at another index.");

        int oldSize = _size;
        if (elementIndex != oldSize)
        {
            HeapEntry entry = heap[oldSize];
            MoveElementToIdx(entry, elementIndex);
            AdjustElementAtIndex(entry.Element!, elementIndex);
        }

        heap[oldSize] = default;

        --_size;
        return removedValue;
    }

    private HeapEntry NewEntry(T element) =>
        new(element, _numericPriorityComparator?.GetPriority(element) ?? 0);

    private void AdjustElementAtIndex(T element, int index)
    {
        SiftDown(index);
        if (_queue[index].Element == element)
        {
            SiftUp(index);
        }
    }

    private void SiftUp(int idx)
    {
        HeapEntry[] heap = _queue;
        HeapEntry currentElement = heap[idx];
        int parentIdx = idx >>> 1;

        while (parentIdx > 0 && IsElementPriorityLessThen(currentElement, heap[parentIdx]))
        {
            MoveElementToIdx(heap[parentIdx], idx);
            idx = parentIdx;
            parentIdx >>>= 1;
        }

        MoveElementToIdx(currentElement, idx);
    }

    private void SiftDown(int idx)
    {
        HeapEntry[] heap = _queue;
        int heapSize = _size;

        HeapEntry currentElement = heap[idx];
        int firstChildIdx = GetSmallerChild(heap, idx, heapSize);

        while (firstChildIdx <= heapSize && IsElementPriorityLessThen(heap[firstChildIdx], currentElement))
        {
            MoveElementToIdx(heap[firstChildIdx], idx);
            idx = firstChildIdx;
            firstChildIdx = GetSmallerChild(heap, idx, heapSize);
        }

        MoveElementToIdx(currentElement, idx);
    }

    /// <summary>Returns the index of the child that comes first, which is larger than the heap if there is
    /// none.</summary>
    private int GetSmallerChild(HeapEntry[] heap, int idx, int heapSize)
    {
        int firstChildIdx = idx << 1;
        int secondChildIdx = firstChildIdx + 1;
        return secondChildIdx <= heapSize && IsElementPriorityLessThen(
            heap[secondChildIdx], heap[firstChildIdx])
            ? secondChildIdx
            : firstChildIdx;
    }

    private bool IsElementPriorityLessThen(in HeapEntry a, in HeapEntry b) =>
        _numericPriorityComparator is not null
            ? a.Priority < b.Priority
            : elementPriorityComparator.ComparePriority(a.Element!, b.Element!) < 0;

    private int IncreaseSizeByOne()
    {
        int oldArraySize = _queue.Length;
        int minRequiredNewSize = ++_size;
        if (minRequiredNewSize >= oldArraySize)
        {
            int grow = oldArraySize < 64 ? oldArraySize + 2 : oldArraySize >> 1;
            ResizeQueueArray(oldArraySize + (long)grow, minRequiredNewSize + 1L);
        }

        // TODO implement shrinking as well?
        return minRequiredNewSize;
    }
}
