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

using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Api.TypeUtils.Runtime;
using FlinkNet.Core.Memory;
using FlinkNet.Tests.Api.TypeUtils.Runtime;
using FlinkNet.Types;
using Xunit;
using static FlinkNet.Tests.Api.Common.TypeUtils.SerializerTestUtils;

namespace FlinkNet.Tests.Api.Common.TypeUtils.Base;

/// <summary>A test for the <see cref="SetSerializer{T}"/>.</summary>
public class SetSerializerTest : SerializerTestBase<ISet<long?>>
{
    protected override TypeSerializer<ISet<long?>> CreateSerializer() =>
        new SetSerializer<long?>(new ConvertingSerializer<long?, long>(LongSerializer.Instance));

    protected override int ExpectedLength => -1;

    protected override ISet<long?>[] GetTestData()
    {
        var rnd = new Random(123654789);
        return
        [
            // empty sets
            new HashSet<long?>(),
            new SortedSet<long?>(),

            // single element sets
            new HashSet<long?> { 12345L },
            new SortedSet<long?> { 777888L },

            // longer sets
            Enumerable.Range(0, 100).Select(_ => (long?)rnd.NextInt64()).ToHashSet(),
            Enumerable.Range(0, 30).Select(i => (long?)i).ToHashSet(),

            // null-value sets
            new HashSet<long?> { null },
            new HashSet<long?> { 1L, null, -1L },
        ];
    }

    protected override bool DeepEquals(ISet<long?> expected, ISet<long?> actual) =>
        expected.SetEquals(actual);

    [Fact]
    public void TestFormat()
    {
        var serializer =
            new SetSerializer<int?>(new ConvertingSerializer<int?, int>(IntSerializer.Instance));

        Assert.Equal(
            "00000002010000000002",
            Convert.ToHexString(Write(serializer, new HashSet<int?> { null, 2 })));
    }

    [Fact]
    public void TestNull()
    {
        Assert.Throws<ArgumentNullException>(() => Write(CreateSerializer(), null!));
        Assert.Throws<ArgumentNullException>(() => CreateSerializer().Copy(null!));
    }

    [Fact]
    public void TestProperties()
    {
        var serializer = new SetSerializer<IntValue>(IntValueSerializer.Instance);
        var equalSerializer = new SetSerializer<IntValue>(IntValueSerializer.Instance);
        var statefulSerializer = new SetSerializer<IntValue>(
            new RecordingSerializer<IntValue>((value, number) => value.SetValue(number)));

        Assert.False(serializer.IsImmutableType);
        Assert.Same(IntValueSerializer.Instance, serializer.ElementSerializer);
        Assert.Equal(serializer, equalSerializer);
        Assert.Equal(serializer.GetHashCode(), equalSerializer.GetHashCode());
        Assert.False(serializer.Equals(statefulSerializer));
        Assert.False(serializer.Equals(new ListSerializer<IntValue>(IntValueSerializer.Instance)));

        Assert.Same(serializer, serializer.Duplicate());
        var duplicate = Assert.IsType<SetSerializer<IntValue>>(statefulSerializer.Duplicate());
        Assert.Equal(statefulSerializer, duplicate);
        Assert.NotSame(statefulSerializer.ElementSerializer, duplicate.ElementSerializer);
    }

    /// <summary>The elements are copied, too. Their serializer does not have to support null.</summary>
    [Fact]
    public void TestCopyOfElements()
    {
        var serializer = new SetSerializer<IntValue?>(IntValueSerializer.Instance!);
        var element = new IntValue(1);

        ISet<IntValue?> copy = serializer.Copy(new HashSet<IntValue?> { element, null });
        element.SetValue(2);

        Assert.Equal(2, copy.Count);
        Assert.Contains(null, copy);
        Assert.Contains(new IntValue(1), copy);
    }

    /// <summary>A null element (valid for a Java Integer) cannot be represented by a non-nullable value
    /// type and must be rejected, not replaced with default(T).</summary>
    [Fact]
    public void TestNullElementForNonNullableValueTypeIsRejected()
    {
        var serializer = new SetSerializer<int>(IntSerializer.Instance);

        var exception = Assert.Throws<IOException>(() => Read(serializer, [0, 0, 0, 1, 1]));
        Assert.Contains("the non-nullable element type System.Int32", exception.Message);
    }

    /// <summary>Java restores sets into a HashSet, whose Double elements -0.0 and 0.0 are
    /// distinct.</summary>
    [Fact]
    public void TestSignedZerosStayDistinct()
    {
        var output = new DataOutputSerializer(64);
        output.WriteInt(2);
        foreach (double element in new[] { -0.0, 0.0 })
        {
            output.WriteBoolean(false);
            output.WriteDouble(element);
        }

        var serializer = new SetSerializer<double>(DoubleSerializer.Instance);
        ISet<double> restored = Read(serializer, output.GetCopyOfBuffer());
        Assert.Equal(2, restored.Count);
        Assert.Equal(2, serializer.Copy(restored).Count);

        ISet<double> created = serializer.CreateInstance();
        created.UnionWith([-0.0, 0.0]);
        Assert.Equal(2, created.Count);
    }

    /// <summary>A Java HashSet finds a list by an equal list.</summary>
    [Fact]
    public void TestCollectionsAreFoundByEqualCollections()
    {
        var serializer = new SetSerializer<IList<int>>(new ListSerializer<int>(IntSerializer.Instance));
        var set = new HashSet<IList<int>> { new List<int> { 1, 2 } };

        Assert.Contains([1, 2], Read(serializer, Write(serializer, set)));
        Assert.Contains([1, 2], serializer.Copy(set));
    }
}
