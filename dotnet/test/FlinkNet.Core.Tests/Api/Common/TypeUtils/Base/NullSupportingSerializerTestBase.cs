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
using FlinkNet.Api.Tuples;
using FlinkNet.Api.TypeUtils.Runtime;
using FlinkNet.Core.Memory;
using Xunit;
using static FlinkNet.Tests.Api.Common.TypeUtils.SerializerTestUtils;

namespace FlinkNet.Tests.Api.Common.TypeUtils.Base;

/// <summary>Tests for a <see cref="NullSupportingSerializer{T}"/>.</summary>
public abstract class NullSupportingSerializerTestBase<T> : SerializerTestBase<T>
    where T : struct
{
    /// <summary>Returns values in the form in which Flink's own class writes them. Bytes that the port
    /// adds follow after a blank.</summary>
    protected abstract (T? Value, string Data)[] GetSerializedData();

    /// <summary>Returns the value of the instance that Flink's own class creates.</summary>
    protected abstract T ExpectedInstance { get; }

    private NullSupportingSerializer<T> CreateNullSupportingSerializer() =>
        Assert.IsAssignableFrom<NullSupportingSerializer<T>>(CreateSerializer());

    [Fact]
    public void TestCreateInstance()
    {
        Assert.True(CreateSerializer().IsImmutableType);
        Assert.Equal(ExpectedInstance, CreateSerializer().CreateInstance());
    }

    [Fact]
    public void TestSerializedFormat()
    {
        TypeSerializer<T?> serializer = new ConvertingSerializer<T?, T>(CreateSerializer());
        Assert.Contains(GetSerializedData(), example => example.Value is null);
        foreach ((T? value, string expected) in GetSerializedData())
        {
            byte[] data = Convert.FromHexString(expected.Replace(" ", ""));
            Assert.Equal(Convert.ToHexString(data), Convert.ToHexString(Write(serializer, value)));
            Assert.Equal(data, Copy(serializer, data));

            T? read = Read(serializer, data);
            Assert.Equal(value is null, read is null);
            if (value is not null)
            {
                AssertDeepEquals(value.Value, read!.Value, "The deserialized value");
            }
        }
    }

    /// <summary>A type that is not nullable cannot represent null.</summary>
    [Fact]
    public void TestNull()
    {
        NullSupportingSerializer<T> serializer = CreateNullSupportingSerializer();
        var output = new DataOutputSerializer(16);
        serializer.SerializeNull(output);
        var input = new DataInputDeserializer(output.GetCopyOfBuffer());

        Assert.False(serializer.TryDeserialize(input, out _));
        Assert.Equal(0, input.Available);
        var exception = Assert.Throws<IOException>(() => Read(serializer, output.GetCopyOfBuffer()));
        Assert.Contains($"the non-nullable value type {typeof(T)} cannot represent", exception.Message);
    }

    /// <summary>As in Java, a list needs no flags for null elements if their serializer supports
    /// null.</summary>
    [Fact]
    public void TestNullIsSupported()
    {
        var serializer = new ConvertingSerializer<T?, T>(CreateSerializer());

        Assert.True(NullableSerializer.CheckIfNullSupported(serializer));
        Assert.Null(serializer.Copy(null));
    }

    [Fact]
    public void TestNullableFieldOfTuple()
    {
        TypeSerializer<Tuple3<string, T?, int>> serializer =
            TupleSerializer<Tuple3<string, T?, int>>.ForFields(
                StringSerializer.Instance, CreateSerializer(), IntSerializer.Instance);
        T?[] values = [null, .. GetTestData()];
        foreach (T? value in values)
        {
            var tuple = new Tuple3<string, T?, int>("a", value, 5);
            // the values of the reused tuple have to be replaced, also by null
            var reuse = new Tuple3<string, T?, int>("b", GetTestData()[1], 6);

            byte[] data = Write(serializer, tuple);
            Assert.Equal(data, Copy(serializer, data));
            Assert.Equal(tuple, Read(serializer, data));
            Assert.Equal(tuple, Read(serializer, data, reuse));
            Assert.Equal(tuple, serializer.Copy(tuple));
        }
    }

    /// <summary>A null that was written for a nullable field cannot be read into one that is not
    /// nullable.</summary>
    [Fact]
    public void TestNullForNonNullableFieldOfTuple()
    {
        TypeSerializer<T> serializer = CreateSerializer();
        byte[] data = Write(TupleSerializer<Tuple1<T?>>.ForFields(serializer), new Tuple1<T?>(null));

        var exception = Assert.Throws<ArgumentNullException>(
            () => Read(TupleSerializer<Tuple1<T>>.ForFields(serializer), data));

        Assert.StartsWith($"Field 0 has the non-nullable value type {typeof(T)}", exception.Message);
    }
}
