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
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.TypeUtils;
using FlinkNet.Tests.Api.Common.TypeUtils;
using Xunit;

namespace FlinkNet.Tests.Api.TypeUtils;

/// <summary>Test for <see cref="NullableSetTypeInfo{T}"/>.</summary>
public class NullableSetTypeInfoTest : TypeInformationTestBase
{
    protected override TypeInformation[] GetTestData() =>
    [
        new NullableSetTypeInfo<string>(BasicTypeInfo.StringTypeInfo),
        new NullableSetTypeInfo<bool>(BasicTypeInfo.BooleanTypeInfo),
        new NullableSetTypeInfo<int?>(),
        new NullableSetTypeInfo<int>(),
        // the same type of elements with other type information
        new NullableSetTypeInfo<IList<int>>(new ListTypeInfo<int>()),
        new NullableSetTypeInfo<IList<int>>(new NullableListTypeInfo<int>()),
    ];

    [Fact]
    public void TestProperties()
    {
        var typeInfo = new NullableSetTypeInfo<string>();

        Assert.False(typeInfo.IsBasicType);
        Assert.False(typeInfo.IsTupleType);
        Assert.False(typeInfo.IsKeyType);
        Assert.Equal(0, typeInfo.Arity);
        Assert.Equal(1, typeInfo.TotalFields);
        Assert.Equal(typeof(ISet<string>), typeInfo.TypeClass);
        Assert.Equal("NullableSet<String>", typeInfo.ToString());
        Assert.Equal(typeInfo, new NullableSetTypeInfo<string>(BasicTypeInfo.StringTypeInfo));
        Assert.Equal(
            typeInfo.GetHashCode(),
            new NullableSetTypeInfo<string>(BasicTypeInfo.StringTypeInfo).GetHashCode());

        // the elements are the same, but only one of these accepts null
        Assert.False(typeInfo.Equals(new SetTypeInfo<string>()));
        Assert.False(new SetTypeInfo<string>().Equals(typeInfo));
    }

    [Fact]
    public void TestElementType()
    {
        Assert.Same(BasicTypeInfo.StringTypeInfo, new NullableSetTypeInfo<string>().ElementTypeInfo);
        Assert.Throws<ArgumentNullException>(() => new NullableSetTypeInfo<string>(null!));

        var exception = Assert.Throws<InvalidTypesException>(() => new NullableSetTypeInfo<object>());
        Assert.StartsWith(
            $"Cannot create type information for type 'System.Object' in '{typeof(ISet<object>)}': ",
            exception.Message);
    }
}
