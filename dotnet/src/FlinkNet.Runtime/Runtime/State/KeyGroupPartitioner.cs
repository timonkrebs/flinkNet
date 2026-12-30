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

using FlinkNet.Core.Memory;

namespace FlinkNet.Runtime.State;

/// <summary>
/// Class that contains the base algorithm for partitioning data into key-groups. This algorithm currently
/// works with two array (input, output) for optimal algorithmic complexity. Notice that this could also be
/// implemented over a single array, using some cuckoo-hashing-style element replacement. This would have
/// worse algorithmic complexity but better space efficiency. We currently prefer the trade-off in favor of
/// better algorithmic complexity.
/// </summary>
/// <typeparam name="T">type of the partitioned elements.</typeparam>
public sealed class KeyGroupPartitioner<T>
    where T : IKeyed
{
    /// <summary>The input data for the partitioning. All elements to consider must be densely in the index
    /// interval [0, <see cref="_numberOfElements"/>[, without null values.</summary>
    private readonly T[] _partitioningSource;

    /// <summary>The output array for the partitioning. The size must be <see cref="_numberOfElements"/> (or
    /// bigger).</summary>
    private readonly T[] _partitioningDestination;

    /// <summary>Total number of input elements.</summary>
    private readonly int _numberOfElements;

    private readonly KeyGroupRange _keyGroupRange;

    /// <summary>The total number of key-groups in the job.</summary>
    private readonly int _totalKeyGroups;

    /// <summary>Writes one element to the output.</summary>
    private readonly Action<T, IDataOutputView> _elementWriterFunction;

    /// <summary>Cached result.</summary>
    private KeyGroupPartitioningResult<T>? _computedResult;

    /// <summary>
    /// Creates a new <see cref="KeyGroupPartitioner{T}"/>.
    ///
    /// <para>PORT NOTE: Java also takes a function that extracts the key from an element. In the port, the
    /// elements return the hash code of their key themselves.</para>
    /// </summary>
    /// <param name="partitioningSource">the input for the partitioning. All elements must be densely packed
    /// in the index interval [0, <paramref name="numberOfElements"/>[, without null values.</param>
    /// <param name="numberOfElements">the number of elements to consider from the input, starting at input
    /// index 0.</param>
    /// <param name="partitioningDestination">the output of the partitioning. Must have capacity of at least
    /// numberOfElements.</param>
    /// <param name="keyGroupRange">the key-group range of the data that will be partitioned by this
    /// instance.</param>
    /// <param name="totalKeyGroups">the total number of key groups in the job.</param>
    /// <param name="elementWriterFunction">writes one element to the output.</param>
    public KeyGroupPartitioner(
        T[] partitioningSource,
        int numberOfElements,
        T[] partitioningDestination,
        KeyGroupRange keyGroupRange,
        int totalKeyGroups,
        Action<T, IDataOutputView> elementWriterFunction)
    {
        if (partitioningSource == partitioningDestination
            || partitioningSource.Length < numberOfElements
            || partitioningDestination.Length < numberOfElements)
        {
            throw new InvalidOperationException(
                "The partitioning needs two different arrays with space for all elements.");
        }
        _partitioningSource = partitioningSource;
        _partitioningDestination = partitioningDestination;
        _numberOfElements = numberOfElements;
        _keyGroupRange = keyGroupRange;
        _totalKeyGroups = totalKeyGroups;
        _elementWriterFunction = elementWriterFunction;
    }

    /// <summary>Partitions the data into key-groups and returns the result as a
    /// <see cref="KeyGroupPartitioningResult{T}"/>.</summary>
    public KeyGroupPartitioningResult<T> PartitionByKeyGroup()
    {
        if (_computedResult is null)
        {
            int firstKeyGroup = _keyGroupRange.StartKeyGroup;

            // This is a helper array that caches the key-group for each element, so we do not have to compute
            // them twice.
            var elementKeyGroups = new int[_numberOfElements];

            // This bookkeeping array is used to count the elements in each key-group. In a second step, it is
            // transformed into a histogram by accumulation.
            var counterHistogram = new int[_keyGroupRange.NumberOfKeyGroups];

            // iterate over the input data and report the key-group for each element
            for (int i = 0; i < elementKeyGroups.Length; ++i)
            {
                int keyGroup = KeyGroupRangeAssignment.ComputeKeyGroupForKeyHash(
                    _partitioningSource[i].KeyHashCode, _totalKeyGroups);
                if (!_keyGroupRange.Contains(keyGroup))
                {
                    throw KeyGroupRangeOffsets.NewIllegalKeyGroupException(keyGroup, _keyGroupRange);
                }
                elementKeyGroups[i] = keyGroup - firstKeyGroup;
                ++counterHistogram[keyGroup - firstKeyGroup];
            }

            // create a histogram from the counts per key-group
            int sum = 0;
            for (int i = 0; i < counterHistogram.Length; ++i)
            {
                int currentSlotValue = counterHistogram[i];
                counterHistogram[i] = sum;
                sum += currentSlotValue;
            }

            // We repartition the entries by their pre-computed key-groups, using the histogram values as
            // write indexes
            for (int i = 0; i < elementKeyGroups.Length; ++i)
            {
                _partitioningDestination[counterHistogram[elementKeyGroups[i]]++] = _partitioningSource[i];
            }
            _computedResult = new KeyGroupPartitioningResult<T>(
                _elementWriterFunction, firstKeyGroup, counterHistogram, _partitioningDestination);
        }
        return _computedResult;
    }
}

/// <summary>This represents the result of key-group partitioning. The data in
/// <paramref name="partitionedElements"/> is partitioned w.r.t. key group range.</summary>
/// <param name="elementWriterFunction">Writes one element to the output.</param>
/// <param name="firstKeyGroup">The first key-group of the range covered in the partitioning.</param>
/// <param name="keyGroupEndOffsets">The exclusive-end-offsets for all key-groups of the covered range for the
/// partitioning. Exclusive-end-offset for key-group n is under keyGroupOffsets[n - firstKeyGroup].</param>
/// <param name="partitionedElements">Array with elements that are partitioned w.r.t. the covered key-group
/// range.</param>
/// <typeparam name="T">type of the partitioned elements.</typeparam>
public sealed class KeyGroupPartitioningResult<T>(
    Action<T, IDataOutputView> elementWriterFunction,
    int firstKeyGroup,
    int[] keyGroupEndOffsets,
    T[] partitionedElements) : IStateKeyGroupWriter
{
    /// <summary>Returns the elements of a key group.</summary>
    public ArraySegment<T> GetElements(int keyGroupId)
    {
        int index = keyGroupId - firstKeyGroup;
        int startOffset = index == 0 ? 0 : keyGroupEndOffsets[index - 1];
        return new ArraySegment<T>(partitionedElements, startOffset, keyGroupEndOffsets[index] - startOffset);
    }

    public void WriteStateInKeyGroup(IDataOutputView output, int keyGroupId)
    {
        ArraySegment<T> elements = GetElements(keyGroupId);

        // write number of mappings in key-group
        output.WriteInt(elements.Count);

        // write mappings
        foreach (T element in elements)
        {
            elementWriterFunction(element, output);
        }
    }
}

/// <summary>General algorithm to read key-grouped state that was written from a
/// <see cref="KeyGroupPartitioningResult{T}"/>.</summary>
/// <param name="readElement">reads one element, and adds it to the state of the key group.</param>
internal sealed class KeyGroupPartitionReader(Action<IDataInputView, int> readElement)
    : IStateSnapshotKeyGroupReader
{
    public void ReadMappingsInKeyGroup(IDataInputView input, int keyGroupId)
    {
        int numElements = input.ReadInt();
        for (int i = 0; i < numElements; i++)
        {
            readElement(input, keyGroupId);
        }
    }
}
