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

using FlinkNet.Api.Common.Functions;
using FlinkNet.Api.Common.Serialization;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Tests.Api.Common.TypeUtils;
using Xunit;
using static FlinkNet.Tests.Api.Common.TypeUtils.SerializerTestUtils;

namespace FlinkNet.Tests.Api.Common.TypeInfo;

/// <summary>Test for <see cref="BasicArrayTypeInfo{T, C}"/>.</summary>
public class BasicArrayTypeInfoTest : TypeInformationTestBase
{
    protected override TypeInformation[] GetTestData() =>
    [
        BasicArrayTypeInfo.StringArrayTypeInfo,
        BasicArrayTypeInfo.BooleanArrayTypeInfo,
        BasicArrayTypeInfo.ByteArrayTypeInfo,
        BasicArrayTypeInfo.ShortArrayTypeInfo,
        BasicArrayTypeInfo.IntArrayTypeInfo,
        BasicArrayTypeInfo.LongArrayTypeInfo,
        BasicArrayTypeInfo.FloatArrayTypeInfo,
        BasicArrayTypeInfo.DoubleArrayTypeInfo,
        BasicArrayTypeInfo.CharArrayTypeInfo,
    ];

    [Fact]
    public void TestProperties()
    {
        BasicArrayTypeInfo<int?[], int> info = BasicArrayTypeInfo.IntArrayTypeInfo;

        Assert.False(info.IsBasicType);
        Assert.False(info.IsTupleType);
        Assert.False(info.IsKeyType);
        Assert.Equal(1, info.Arity);
        Assert.Equal(1, info.TotalFields);
        Assert.Equal(typeof(int?[]), info.TypeClass);
        Assert.Equal(typeof(int), info.ComponentTypeClass);
        Assert.Equal(BasicTypeInfo.IntTypeInfo, info.ComponentInfo);
        Assert.Equal("BasicArrayTypeInfo<" + BasicTypeInfo.IntTypeInfo + ">", info.ToString());
    }

    [Fact]
    public void TestGetInfoFor()
    {
        foreach (TypeInformation info in GetTestData())
        {
            Assert.Same(info, BasicArrayTypeInfo.GetInfoFor(info.TypeClass));
        }
        Assert.Same(BasicArrayTypeInfo.IntArrayTypeInfo, BasicArrayTypeInfo.GetInfoFor<int?[], int>());
        Assert.Null(BasicArrayTypeInfo.GetInfoFor<int[], int>());
        Assert.Null(BasicArrayTypeInfo.GetInfoFor<string[][], string[]>());
        Assert.Throws<InvalidTypesException>(() => BasicArrayTypeInfo.GetInfoFor<string, string>());
    }

    /// <summary>The expected data is that of Java.</summary>
    [Fact]
    public void TestSerializer()
    {
        TypeSerializer<int?[]> serializer =
            BasicArrayTypeInfo.IntArrayTypeInfo.CreateSerializer(new SerializerConfigImpl());
        int?[] array = [1, null];

        byte[] data = Write(serializer, array);
        Assert.Equal("00000002010000000100", Convert.ToHexString(data));
        Assert.Equal(array, Read(serializer, data));
        Assert.Equal(array, serializer.Copy(array));
        Assert.Equal(serializer, WriteAndReadSnapshot(serializer).RestoreSerializer());
    }
}
