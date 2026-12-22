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
using FlinkNet.Core.Memory;
using FlinkNet.Types;
using Xunit;

namespace FlinkNet.Tests.Api.Common.TypeUtils;

/// <summary>
/// Test base for the serializers of the mutable <see cref="IValue"/> types. It adds to
/// <see cref="SerializerTestBase{T}"/> that no instance is shared by accident, that a given
/// instance is really reused, and that the values are written like their primitives.
/// </summary>
public abstract class ValueSerializerTestBase<T> : SerializerTestBase<T>
    where T : class, IValue
{
    /// <summary>Writes the value with the serializer of the primitive type.</summary>
    protected abstract void SerializePrimitive(T value, IDataOutputView output);

    [Fact]
    public void TestCreatesNewInstancesWithoutReuse()
    {
        TypeSerializer<T> serializer = CreateSerializer();
        Assert.False(serializer.IsImmutableType);
        Assert.NotSame(serializer.CreateInstance(), serializer.CreateInstance());

        DataInputDeserializer twice = Serialized(GetTestData()[0], GetTestData()[0]);
        Assert.NotSame(serializer.Deserialize(twice), serializer.Deserialize(twice));
        foreach (T datum in GetTestData())
        {
            Assert.NotSame(datum, serializer.Copy(datum));
        }
    }

    [Fact]
    public void TestFillsAndReturnsTheReusedInstance()
    {
        TypeSerializer<T> serializer = CreateSerializer();
        T copyTarget = serializer.CreateInstance();
        T readTarget = serializer.CreateInstance();
        foreach (T datum in GetTestData())
        {
            Assert.Same(copyTarget, serializer.Copy(datum, copyTarget));
            Assert.True(DeepEquals(datum, copyTarget), $"Copy did not fill the instance: {datum}");

            Assert.Same(readTarget, serializer.Deserialize(readTarget, Serialized(datum)));
            Assert.True(DeepEquals(datum, readTarget), $"Read did not fill the instance: {datum}");
        }
    }

    [Fact]
    public void TestWireFormatEqualsThePrimitives()
    {
        TypeSerializer<T> serializer = CreateSerializer();
        foreach (T datum in GetTestData())
        {
            var value = new DataOutputSerializer(16);
            serializer.Serialize(datum, value);
            var primitive = new DataOutputSerializer(16);
            SerializePrimitive(datum, primitive);
            Assert.Equal(primitive.GetCopyOfBuffer(), value.GetCopyOfBuffer());
        }
    }

    private DataInputDeserializer Serialized(params T[] values)
    {
        var output = new DataOutputSerializer(16);
        foreach (T value in values)
        {
            CreateSerializer().Serialize(value, output);
        }
        return new DataInputDeserializer(output.GetCopyOfBuffer());
    }
}
