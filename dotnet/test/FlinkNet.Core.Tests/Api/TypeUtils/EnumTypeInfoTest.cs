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

using FlinkNet.Api.Common;
using FlinkNet.Api.Common.Serialization;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Api.TypeUtils;
using FlinkNet.Tests.Api.Common.TypeUtils;
using Xunit;

namespace FlinkNet.Tests.Api.TypeUtils;

/// <summary>Test for <see cref="EnumTypeInfo{T}"/>.</summary>
public class EnumTypeInfoTest : TypeInformationTestBase
{
    protected override TypeInformation[] GetTestData() =>
        [new EnumTypeInfo<TestEnum>(), new EnumTypeInfo<AlternativeEnum>()];

    [Fact]
    public void TestProperties()
    {
        var info = new EnumTypeInfo<TestEnum>();
        Assert.Equal(1, info.Arity);
        Assert.Equal(1, info.TotalFields);
        Assert.Equal(typeof(TestEnum), info.TypeClass);
        Assert.False(info.IsBasicType);
        Assert.False(info.IsTupleType);
        Assert.True(info.IsKeyType);
        Assert.Equal("EnumTypeInfo<" + typeof(TestEnum) + ">", info.ToString());
        Assert.Equal(info, new EnumTypeInfo<TestEnum>());
        Assert.Equal(info.GetHashCode(), new EnumTypeInfo<TestEnum>().GetHashCode());
    }

    [Fact]
    public void TestCreateSerializerAndComparator()
    {
        var info = new EnumTypeInfo<TestEnum>();
        Assert.Equal(new EnumSerializer<TestEnum>(), info.CreateSerializer(new SerializerConfigImpl()));

        foreach (bool ascending in new[] { true, false })
        {
            var comparator = Assert.IsType<EnumComparator<TestEnum>>(
                info.CreateComparator(ascending, new ExecutionConfig()));
            Assert.Equal(ascending ? -1 : 1, comparator.Compare(TestEnum.One, TestEnum.Two));
        }
    }

    private enum TestEnum
    {
        One,
        Two,
    }

    private enum AlternativeEnum
    {
        One,
        Two,
    }
}
