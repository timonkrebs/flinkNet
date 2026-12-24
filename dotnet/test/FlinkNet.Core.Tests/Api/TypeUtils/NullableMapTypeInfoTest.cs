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

/// <summary>Test for <see cref="NullableMapTypeInfo{TKey, TValue}"/>.</summary>
public class NullableMapTypeInfoTest : TypeInformationTestBase
{
    protected override TypeInformation[] GetTestData() =>
    [
        new NullableMapTypeInfo<string, int>(BasicTypeInfo.StringTypeInfo, BasicTypeInfo.IntTypeInfo),
        new NullableMapTypeInfo<int, string>(BasicTypeInfo.IntTypeInfo, BasicTypeInfo.StringTypeInfo),
        new NullableMapTypeInfo<string, bool>(),
        new NullableMapTypeInfo<string, int?>(),
        // the same types with other type information
        new NullableMapTypeInfo<IList<int>, IList<int>>(
            new ListTypeInfo<int>(), new ListTypeInfo<int>()),
        new NullableMapTypeInfo<IList<int>, IList<int>>(
            new NullableListTypeInfo<int>(), new ListTypeInfo<int>()),
        new NullableMapTypeInfo<IList<int>, IList<int>>(
            new ListTypeInfo<int>(), new NullableListTypeInfo<int>()),
    ];

    [Fact]
    public void TestProperties()
    {
        var typeInfo = new NullableMapTypeInfo<string, int>();

        Assert.False(typeInfo.IsBasicType);
        Assert.False(typeInfo.IsTupleType);
        Assert.False(typeInfo.IsKeyType);
        Assert.Equal(0, typeInfo.Arity);
        Assert.Equal(1, typeInfo.TotalFields);
        Assert.Equal(typeof(IDictionary<string, int>), typeInfo.TypeClass);
        Assert.Equal("NullableMap<String, Int32>", typeInfo.ToString());
        var equalTypeInfo =
            new NullableMapTypeInfo<string, int>(BasicTypeInfo.StringTypeInfo, BasicTypeInfo.IntTypeInfo);
        Assert.Equal(typeInfo, equalTypeInfo);
        Assert.Equal(typeInfo.GetHashCode(), equalTypeInfo.GetHashCode());

        // the keys and values are the same, but only one of these accepts null
        Assert.False(typeInfo.Equals(new MapTypeInfo<string, int>()));
        Assert.False(new MapTypeInfo<string, int>().Equals(typeInfo));
    }

    [Fact]
    public void TestKeyAndValueType()
    {
        var typeInfo = new NullableMapTypeInfo<string, int>();
        Assert.Same(BasicTypeInfo.StringTypeInfo, typeInfo.KeyTypeInfo);
        Assert.Same(BasicTypeInfo.IntTypeInfo, typeInfo.ValueTypeInfo);
        Assert.Throws<ArgumentNullException>(
            () => new NullableMapTypeInfo<string, int>(null!, BasicTypeInfo.IntTypeInfo));
        Assert.Throws<ArgumentNullException>(
            () => new NullableMapTypeInfo<string, int>(BasicTypeInfo.StringTypeInfo, null!));

        var exception = Assert.Throws<InvalidTypesException>(() => new NullableMapTypeInfo<int, object>());
        Assert.StartsWith(
            "Cannot create type information for type 'System.Object' in"
                + $" '{typeof(IDictionary<int, object>)}': ",
            exception.Message);
    }
}
