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

using FlinkNet.Api.Common.Accumulators;
using FlinkNet.Api.Common.TypeUtils.Base.Arrays;
using FlinkNet.Api.TypeUtils.Runtime;
using FlinkNet.Core.Memory;
using FlinkNet.Types;
using Xunit;

namespace FlinkNet.Tests.Api.Common.Accumulators;

/// <summary>Tests for <see cref="Histogram"/>, <see cref="ListAccumulator{T}"/> and
/// <see cref="SerializedListAccumulator{T}"/>.</summary>
public class CollectionAccumulatorTest
{
    [Fact]
    public void TestHistogram()
    {
        var histogram = new Histogram();
        Assert.Equal("{}", histogram.ToString());

        histogram.Add(5);
        histogram.Add(-1);
        histogram.Add(5);
        Assert.Equal(new SortedDictionary<int, int> { [-1] = 1, [5] = 2 }, histogram.LocalValue);

        Histogram clone = histogram.Clone();
        clone.Add(7);
        Assert.Equal("{-1=1, 5=2, 7=1}", clone.ToString());
        Assert.Equal("{-1=1, 5=2}", histogram.ToString());

        histogram.Merge(clone);
        Assert.Equal("{-1=2, 5=4, 7=1}", histogram.ToString());
        Assert.Equal("{-1=1, 5=2, 7=1}", clone.ToString());

        clone.Merge(clone);
        Assert.Equal("{-1=2, 5=4, 7=2}", clone.ToString());

        histogram.ResetLocal();
        Assert.Empty(histogram.LocalValue);
    }

    [Fact]
    public void TestListAccumulator()
    {
        var list = new ListAccumulator<string?>();
        Assert.Equal("List Accumulator []", list.ToString());

        list.Add("a");
        list.Add(null);
        ListAccumulator<string?> clone = list.Clone();
        clone.Add("c");
        Assert.Equal(["a", null, "c"], clone.LocalValue);
        Assert.Equal(["a", null], list.LocalValue);

        list.Merge(clone);
        Assert.Equal("List Accumulator [a, null, a, null, c]", list.ToString());
        Assert.Equal(["a", null, "c"], clone.LocalValue);

        clone.Merge(clone);
        Assert.Equal(["a", null, "c", "a", null, "c"], clone.LocalValue);

        list.ResetLocal();
        Assert.Empty(list.LocalValue);
    }

    [Fact]
    public void TestSerializedListAccumulator()
    {
        var list = new SerializedListAccumulator<int[]>();
        int[] value = [1, 2];
        PrimitiveArraySerializer<int> serializer = PrimitiveArraySerializer<int>.Instance;

        // changing the object does not change the accumulator
        list.Add(value, serializer);
        value[0] = 3;
        list.Add(value, serializer);
        Assert.Equal([[1, 2], [3, 2]], Deserialize(list));
        Assert.Equal("SerializedListAccumulator: 2 elements", list.ToString());

        SerializedListAccumulator<int[]> clone = list.Clone();
        clone.Add([4], serializer);
        Assert.Equal([[1, 2], [3, 2], [4]], Deserialize(clone));
        Assert.Equal([[1, 2], [3, 2]], Deserialize(list));

        list.Merge(clone);
        Assert.Equal([[1, 2], [3, 2], [1, 2], [3, 2], [4]], Deserialize(list));

        list.ResetLocal();
        Assert.Empty(list.LocalValue);

        List<int[]> Deserialize(SerializedListAccumulator<int[]> accumulator) =>
            SerializedListAccumulator<int[]>.DeserializeList(accumulator.LocalValue, serializer);
    }

    [Fact]
    public void TestSerializedListAccumulatorNeedsSerializer()
    {
        var list = new SerializedListAccumulator<string>();

        Assert.Throws<NotSupportedException>(() => list.Add("a"));

        Assert.Empty(list.LocalValue);
    }

    [Fact]
    public void TestSerializationError()
    {
        var list = new SerializedListAccumulator<FailingValue>();

        var e = Assert.Throws<IOException>(
            () => list.Add(new FailingValue(), new ValueSerializer<FailingValue>()));

        Assert.Equal("Failed to serialize value 'failing'", e.Message);
        Assert.Equal("disk full", e.InnerException!.Message);
        Assert.Empty(list.LocalValue);
    }

    private sealed class FailingValue : IValue
    {
        public void Write(IDataOutputView output) => throw new IOException("disk full");

        public void Read(IDataInputView input) => throw new NotSupportedException();

        public override string ToString() => "failing";
    }
}
