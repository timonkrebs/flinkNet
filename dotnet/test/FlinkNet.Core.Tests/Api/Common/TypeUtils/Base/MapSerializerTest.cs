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
using FlinkNet.Core.Memory;
using FlinkNet.Tests.Api.TypeUtils.Runtime;
using FlinkNet.Types;
using Xunit;

namespace FlinkNet.Tests.Api.Common.TypeUtils.Base;

/// <summary>A test for the <see cref="MapSerializer{TKey,TValue}"/>.</summary>
public class MapSerializerTest : SerializerTestBase<IDictionary<long, string>>
{
    protected override TypeSerializer<IDictionary<long, string>> CreateSerializer() =>
        new MapSerializer<long, string>(LongSerializer.Instance, StringSerializer.Instance);

    protected override int ExpectedLength => -1;

    protected override IDictionary<long, string>[] GetTestData()
    {
        var rnd = new Random(123654789);

        // empty maps
        IDictionary<long, string> map1 = new Dictionary<long, string>();

        // single element maps
        IDictionary<long, string> map2 = new Dictionary<long, string> { { 0L, "hello" } };

        // longer maps
        IDictionary<long, string> map3 = new Dictionary<long, string>();
        for (int i = 0; i < 200; i++)
        {
            map3[rnd.NextInt64()] = rnd.NextInt64().ToString();
        }

        // null-value maps (Flink's map format supports null values via a flag)
        IDictionary<long, string> map4 = new Dictionary<long, string>
        {
            { 0L, null! },
            { 5L, "value" },
            { -12L, null! },
        };

        return [map1, map2, map3, map4];
    }

    protected override bool DeepEquals(
        IDictionary<long, string> expected, IDictionary<long, string> actual)
    {
        if (expected.Count != actual.Count)
        {
            return false;
        }
        foreach (KeyValuePair<long, string> entry in expected)
        {
            if (!actual.TryGetValue(entry.Key, out string? actualValue)
                || !Equals(entry.Value, actualValue))
            {
                return false;
            }
        }
        return true;
    }

    [Fact]
    public void TestDuplicateAndEquality()
    {
        TypeSerializer<IntValue> stateless = IntValueSerializer.Instance;
        var stateful = new RecordingSerializer<IntValue>((value, number) => value.SetValue(number));
        MapSerializer<IntValue, IntValue>[] serializers =
        [
            new(stateless, stateless), new(stateful, stateless), new(stateless, stateful),
        ];

        Assert.Same(serializers[0], serializers[0].Duplicate());
        Assert.All(
            serializers[1..], serializer => Assert.NotSame(serializer, serializer.Duplicate()));
        Assert.All(serializers, serializer => Assert.Equal(serializer, serializer.Duplicate()));
        Assert.False(serializers[0].Equals(serializers[1]));
        Assert.False(serializers[0].Equals(serializers[2]));
    }

    [Fact]
    public void TestCopyOfKeysAndValues()
    {
        var serializer = new MapSerializer<IntValue, IntValue?>(
            IntValueSerializer.Instance, IntValueSerializer.Instance!);
        var key = new IntValue(1);
        var value = new IntValue(2);

        IDictionary<IntValue, IntValue?> copy = serializer.Copy(
            new Dictionary<IntValue, IntValue?> { [key] = value, [new IntValue(3)] = null });
        key.SetValue(4);
        value.SetValue(5);

        Assert.Equal(2, copy.Count);
        Assert.Equal(new IntValue(2), copy[new IntValue(1)]);
        Assert.Null(copy[new IntValue(3)]);
    }

    [Fact]
    public void TestNull()
    {
        TypeSerializer<IDictionary<long, string>> serializer = CreateSerializer();
        Assert.Throws<ArgumentNullException>(() => SerializerTestUtils.Write(serializer, null!));
        Assert.Throws<ArgumentNullException>(() => serializer.Copy(null!));
        Assert.Throws<ArgumentNullException>(() => serializer.Copy(null!, serializer.CreateInstance()));
    }

    /// <summary>A null value (valid for a Java Integer map value) cannot be represented by a
    /// non-nullable value type and must be rejected, not replaced with default(TValue).</summary>
    [Fact]
    public void TestNullValueForNonNullableValueTypeIsRejected()
    {
        var output = new DataOutputSerializer(32);
        output.WriteInt(1);
        StringSerializer.Instance.Serialize("k", output);
        output.WriteBoolean(true); // null value flag

        var serializer = new MapSerializer<string, int>(StringSerializer.Instance, IntSerializer.Instance);
        Assert.Throws<IOException>(
            () => serializer.Deserialize(new DataInputDeserializer(output.GetCopyOfBuffer())));
    }

    /// <summary>A null key (valid in a Java HashMap with a null-capable key serializer) cannot be
    /// held by a .NET dictionary and must be rejected with a clear error.</summary>
    [Fact]
    public void TestNullKeyIsRejected()
    {
        var output = new DataOutputSerializer(32);
        output.WriteInt(1);
        StringSerializer.Instance.Serialize(null!, output); // null key
        output.WriteBoolean(false);
        StringSerializer.Instance.Serialize("v", output);

        var serializer =
            new MapSerializer<string, string>(StringSerializer.Instance, StringSerializer.Instance);
        IOException e = Assert.Throws<IOException>(
            () => serializer.Deserialize(new DataInputDeserializer(output.GetCopyOfBuffer())));
        Assert.Contains("null key", e.Message);
    }

    /// <summary>
    /// Java restores maps into a HashMap, whose Double keys -0.0 and 0.0 are distinct (verified
    /// on a JDK); the restored, copied and newly created maps keep both keys instead of letting
    /// one overwrite the other.
    /// </summary>
    [Fact]
    public void TestSignedZeroKeysStayDistinct()
    {
        var output = new DataOutputSerializer(64);
        output.WriteInt(2);
        DoubleSerializer.Instance.Serialize(-0.0, output);
        output.WriteBoolean(false);
        StringSerializer.Instance.Serialize("negative", output);
        DoubleSerializer.Instance.Serialize(0.0, output);
        output.WriteBoolean(false);
        StringSerializer.Instance.Serialize("positive", output);

        var serializer =
            new MapSerializer<double, string>(DoubleSerializer.Instance, StringSerializer.Instance);
        IDictionary<double, string> restored =
            serializer.Deserialize(new DataInputDeserializer(output.GetCopyOfBuffer()));
        Assert.Equal(2, restored.Count);
        Assert.Equal("negative", restored[-0.0]);
        Assert.Equal("positive", restored[0.0]);

        IDictionary<double, string> copy = serializer.Copy(restored);
        Assert.Equal(2, copy.Count);
        Assert.Equal("negative", copy[-0.0]);

        IDictionary<double, string> created = serializer.CreateInstance();
        created[-0.0] = "negative";
        created[0.0] = "positive";
        Assert.Equal(2, created.Count);
    }

    /// <summary>A Java HashMap finds a list key by an equal list; the restored and copied maps
    /// must too, instead of comparing list keys by reference.</summary>
    [Fact]
    public void TestCollectionKeysAreFoundByEqualCollections()
    {
        var serializer = new MapSerializer<IList<int>, string>(
            new ListSerializer<int>(IntSerializer.Instance), StringSerializer.Instance);
        var source = new Dictionary<IList<int>, string> { { new List<int> { 1, 2 }, "v" } };

        var output = new DataOutputSerializer(64);
        serializer.Serialize(source, output);
        IDictionary<IList<int>, string> restored =
            serializer.Deserialize(new DataInputDeserializer(output.GetCopyOfBuffer()));
        IDictionary<IList<int>, string> copy = serializer.Copy(source);

        Assert.True(restored.TryGetValue(new List<int> { 1, 2 }, out string? fromRestored));
        Assert.Equal("v", fromRestored);
        Assert.True(copy.ContainsKey(new List<int> { 1, 2 }));
    }
}
