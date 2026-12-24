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

using FlinkNet.Api.Common.Serialization;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Common.TypeUtils.Base.Arrays;
using FlinkNet.Api.TypeUtils;
using Xunit;

namespace FlinkNet.Tests.Api.Common.TypeUtils.Base.Arrays;

/// <summary>Migration tests for primitive array type serializers' snapshots.</summary>
public class PrimitiveArraySerializerUpgradeTest : TypeSerializerUpgradeTestBase
{
    [Fact]
    public void TestBooleanArray() => AssertUpgrade<bool>([true, false]);

    [Fact]
    public void TestByteArray() => AssertUpgrade<byte>([0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);

    [Fact]
    public void TestSByteArray() => AssertUpgrade<sbyte>([0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);

    [Fact]
    public void TestCharArray() => AssertUpgrade<char>(['\0', '\u0001', '\u0002', '\u0003', '\u0004']);

    [Fact]
    public void TestDoubleArray() => AssertUpgrade<double>([0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);

    [Fact]
    public void TestFloatArray() => AssertUpgrade<float>([0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);

    [Fact]
    public void TestIntArray() => AssertUpgrade<int>([0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);

    [Fact]
    public void TestLongArray() => AssertUpgrade<long>([0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);

    [Fact]
    public void TestShortArray() => AssertUpgrade<short>([0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);

    [Fact]
    public void TestStringArray()
    {
        string[] data = ["0", "1", "2", "3", "4", "5", "6", "7", "8", "9"];
        TypeSerializer<string[]> serializer = CreateSerializer<string[]>();
        Assert.IsType<StringArraySerializer>(serializer);
        AssertUpgrade(serializer, data, CreateSerializer<string[]>(), Compatibility.AsIs, data, [""]);
    }

    /// <summary>The runtime treats an <c>sbyte[]</c> as a <c>byte[]</c>, but their serializers are not
    /// compatible.</summary>
    [Fact]
    public void TestOtherElementType()
    {
        TypeSerializerSnapshot old = SerializerTestUtils.WriteAndReadSnapshot(CreateSerializer<byte[]>());

        Assert.True(
            CreateSerializer<sbyte[]>().SnapshotConfiguration()
                .ResolveSchemaCompatibilityUntyped(old)
                .IsIncompatible());
    }

    private static void AssertUpgrade<T>(T[] data)
        where T : struct
    {
        TypeSerializer<T[]> serializer = CreateSerializer<T[]>();
        Assert.IsType<PrimitiveArraySerializer<T>>(serializer);
        AssertUpgrade(serializer, data, CreateSerializer<T[]>(), Compatibility.AsIs, data, [default]);
    }

    private static TypeSerializer<T> CreateSerializer<T>() =>
        TypeExtractor.CreateTypeInfo<T>().CreateSerializer(new SerializerConfigImpl());
}
