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
using FlinkNet.Runtime.State;
using Xunit;

namespace FlinkNet.Tests.Runtime.State;

/// <summary>Tests for <see cref="KeyGroupPartitioner{T}"/> (Java's <c>KeyGroupPartitionerTestBase</c>, whose
/// only implementation partitions timers).</summary>
public class KeyGroupPartitionerTest
{
    // Test with 5 key-groups.
    private static readonly KeyGroupRange Range = new(0, 4);

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(10)]
    public void TestPartitionByKeyGroup(int testSize)
    {
        Element[] data = GenerateTestInput(testSize);
        var allElements = new HashSet<Element>(data[..testSize], ReferenceEqualityComparer.Instance);
        Assert.Equal(testSize, allElements.Count);

        int currentKeyGroup = 0;
        KeyGroupPartitioner<Element> testInstance = CreatePartitioner(
            data,
            testSize,
            (element, _) =>
            {
                Assert.True(allElements.Remove(element));
                Assert.Equal(currentKeyGroup, KeyGroupOf(element));
            });
        KeyGroupPartitioningResult<Element> result = testInstance.PartitionByKeyGroup();
        var output = new DataOutputSerializer(16);
        for (; currentKeyGroup < Range.NumberOfKeyGroups; ++currentKeyGroup)
        {
            result.WriteStateInKeyGroup(output, currentKeyGroup);
        }

        Assert.Empty(allElements);
        // the number of elements of each key group
        Assert.Equal(4 * Range.NumberOfKeyGroups, output.Length);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(10)]
    public void TestPartitionByKeyGroupWithIterator(int testSize)
    {
        Element[] data = GenerateTestInput(testSize);
        ILookup<int, Element> partitionedData = data[..testSize].ToLookup(KeyGroupOf);

        KeyGroupPartitioningResult<Element> result =
            CreatePartitioner(data, testSize, (_, _) => { }).PartitionByKeyGroup();
        for (int keyGroup = 0; keyGroup < Range.NumberOfKeyGroups; ++keyGroup)
        {
            Assert.Equal(partitionedData[keyGroup], result.GetElements(keyGroup));
        }
    }

    /// <summary>Not in Java: key groups can start at another number than 0, and elements of other key groups
    /// are recognized.</summary>
    [Fact]
    public void TestPartOfKeyGroups()
    {
        const int totalKeyGroups = 5;
        var range = new KeyGroupRange(2, 3);
        Element[] data = GenerateTestInput(100)
            .Where(element => element is not null && range.Contains(KeyGroupOf(element)))
            .ToArray();
        ILookup<int, Element> partitionedData = data.ToLookup(KeyGroupOf);

        KeyGroupPartitioningResult<Element> result =
            new KeyGroupPartitioner<Element>(
                data,
                data.Length,
                new Element[data.Length],
                range,
                totalKeyGroups,
                (_, _) => { }).PartitionByKeyGroup();
        Assert.Equal(partitionedData[2], result.GetElements(2));
        Assert.Equal(partitionedData[3], result.GetElements(3));

        var partitioner = new KeyGroupPartitioner<Element>(
            data,
            data.Length,
            new Element[data.Length],
            new KeyGroupRange(3, 4),
            totalKeyGroups,
            (_, _) => { });
        Assert.Throws<ArgumentException>(partitioner.PartitionByKeyGroup);
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestWrongArrays()
    {
        Element[] data = GenerateTestInput(10);
        Assert.Throws<InvalidOperationException>(() =>
            new KeyGroupPartitioner<Element>(data, 10, data, Range, 5, (_, _) => { }));
        Assert.Throws<InvalidOperationException>(() =>
            new KeyGroupPartitioner<Element>(data, 10, new Element[9], Range, 5, (_, _) => { }));
        Assert.Throws<InvalidOperationException>(() =>
            new KeyGroupPartitioner<Element>(data, 16, new Element[16], Range, 5, (_, _) => { }));
    }

    private static int KeyGroupOf(Element element) =>
        KeyGroupRangeAssignment.AssignToKeyGroup(element.Key, Range.NumberOfKeyGroups);

    private static Element[] GenerateTestInput(int numElementsToGenerate)
    {
        var random = new Random(0x42);
        var partitioningIn =
            new Element[numElementsToGenerate > 1 ? numElementsToGenerate + 5 : numElementsToGenerate];
        for (int i = 0; i < numElementsToGenerate; ++i)
        {
            partitioningIn[i] = new Element(random.Next(20));
        }
        return partitioningIn;
    }

    private static KeyGroupPartitioner<Element> CreatePartitioner(
        Element[] data, int numElements, Action<Element, IDataOutputView> elementWriterFunction) =>
        new(
            data,
            numElements,
            new Element[numElements],
            Range,
            Range.NumberOfKeyGroups,
            elementWriterFunction);

    private sealed class Element(int key) : IKeyed<int>
    {
        public int Key { get; } = key;
    }
}
