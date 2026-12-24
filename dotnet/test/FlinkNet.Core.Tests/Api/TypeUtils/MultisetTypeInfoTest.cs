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
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Api.TypeUtils;
using FlinkNet.Tests.Api.Common.TypeUtils;
using Xunit;

namespace FlinkNet.Tests.Api.TypeUtils;

/// <summary>Test for <see cref="MultisetTypeInfo{T}"/>.</summary>
public class MultisetTypeInfoTest : TypeInformationTestBase
{
    protected override TypeInformation[] GetTestData() =>
    [
        new MultisetTypeInfo<string>(BasicTypeInfo.StringTypeInfo),
        new MultisetTypeInfo<int>(BasicTypeInfo.IntTypeInfo),
        new MultisetTypeInfo<long>(),
    ];

    [Fact]
    public void TestProperties()
    {
        var typeInfo = new MultisetTypeInfo<string>();

        Assert.Same(BasicTypeInfo.StringTypeInfo, typeInfo.ElementTypeInfo);
        Assert.Same(BasicTypeInfo.IntTypeInfo, typeInfo.ValueTypeInfo);
        Assert.Equal(typeof(IDictionary<string, int>), typeInfo.TypeClass);
        Assert.Equal("Multiset<String>", typeInfo.ToString());
        Assert.Equal(typeInfo, MultisetTypeInfo.GetInfoFor(BasicTypeInfo.StringTypeInfo));
        Assert.Equal(
            new MapSerializer<string, int>(StringSerializer.Instance, IntSerializer.Instance),
            typeInfo.CreateSerializer(new SerializerConfigImpl()));
        Assert.Throws<ArgumentNullException>(() => MultisetTypeInfo.GetInfoFor<string>(null!));

        // a map from strings to numbers is not a multiset
        Assert.False(typeInfo.Equals(new MapTypeInfo<string, int>()));
        Assert.False(new MapTypeInfo<string, int>().Equals(typeInfo));
    }
}
