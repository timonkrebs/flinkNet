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
using FlinkNet.Api.Common.TypeUtils.Base.Arrays;
using FlinkNet.Tests.Api.Common.TypeUtils;
using Xunit;

namespace FlinkNet.Tests.Api.Common.TypeInfo;

/// <summary>Test for <see cref="PrimitiveArrayTypeInfo{T}"/>.</summary>
public class PrimitiveArrayTypeInfoTest : TypeInformationTestBase
{
    protected override TypeInformation[] GetTestData() =>
    [
        PrimitiveArrayTypeInfo.BooleanPrimitiveArrayTypeInfo,
        PrimitiveArrayTypeInfo.BytePrimitiveArrayTypeInfo,
        PrimitiveArrayTypeInfo.SBytePrimitiveArrayTypeInfo,
        PrimitiveArrayTypeInfo.ShortPrimitiveArrayTypeInfo,
        PrimitiveArrayTypeInfo.IntPrimitiveArrayTypeInfo,
        PrimitiveArrayTypeInfo.LongPrimitiveArrayTypeInfo,
        PrimitiveArrayTypeInfo.FloatPrimitiveArrayTypeInfo,
        PrimitiveArrayTypeInfo.DoublePrimitiveArrayTypeInfo,
        PrimitiveArrayTypeInfo.CharPrimitiveArrayTypeInfo,
    ];

    [Fact]
    public void TestProperties()
    {
        PrimitiveArrayTypeInfo<int[]> info = PrimitiveArrayTypeInfo.IntPrimitiveArrayTypeInfo;

        Assert.False(info.IsBasicType);
        Assert.False(info.IsTupleType);
        Assert.True(info.IsKeyType);
        Assert.True(info.IsSortKeyType);
        Assert.Equal(1, info.Arity);
        Assert.Equal(1, info.TotalFields);
        Assert.Equal(typeof(int[]), info.TypeClass);
        Assert.Equal(typeof(int), info.ComponentClass);
        Assert.Equal(BasicTypeInfo.IntTypeInfo, info.ComponentType);
        Assert.Equal("Int32[]", info.ToString());
        Assert.Same(
            PrimitiveArraySerializer<int>.Instance, info.CreateSerializer(new SerializerConfigImpl()));
    }

    /// <summary>Java's <c>byte</c> is an <c>sbyte</c>.</summary>
    [Fact]
    public void TestComponentTypeOfBytes()
    {
        Assert.Equal(typeof(byte), PrimitiveArrayTypeInfo.BytePrimitiveArrayTypeInfo.ComponentClass);
        Assert.Null(PrimitiveArrayTypeInfo.BytePrimitiveArrayTypeInfo.ComponentType);
        Assert.Equal(
            BasicTypeInfo.ByteTypeInfo, PrimitiveArrayTypeInfo.SBytePrimitiveArrayTypeInfo.ComponentType);
    }

    [Fact]
    public void TestGetInfoFor()
    {
        foreach (TypeInformation info in GetTestData())
        {
            Assert.Same(info, PrimitiveArrayTypeInfo.GetInfoFor(info.TypeClass));
        }
        Assert.Same(
            PrimitiveArrayTypeInfo.IntPrimitiveArrayTypeInfo, PrimitiveArrayTypeInfo.GetInfoFor<int[]>());
        Assert.Null(PrimitiveArrayTypeInfo.GetInfoFor<int?[]>());
        Assert.Null(PrimitiveArrayTypeInfo.GetInfoFor<string[]>());
        Assert.Null(PrimitiveArrayTypeInfo.GetInfoFor<int[][]>());

        // the runtime treats a uint[] as an int[]
        Assert.Null(PrimitiveArrayTypeInfo.GetInfoFor<uint[]>());

        var exception =
            Assert.Throws<InvalidTypesException>(() => PrimitiveArrayTypeInfo.GetInfoFor<int>());
        Assert.Equal("The given class is no array.", exception.Message);
    }
}
