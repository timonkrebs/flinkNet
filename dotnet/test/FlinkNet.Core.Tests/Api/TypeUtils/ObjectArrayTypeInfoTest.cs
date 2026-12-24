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

/// <summary>Test for <see cref="ObjectArrayTypeInfo{T, C}"/>.</summary>
public class ObjectArrayTypeInfoTest : TypeInformationTestBase
{
    protected override TypeInformation[] GetTestData() =>
    [
        ObjectArrayTypeInfo.GetInfoFor(new PojoTypeInfo<TestClass>([])),
        ObjectArrayTypeInfo.GetInfoFor(TypeInformation.Of<TestClass>()),
        ObjectArrayTypeInfo.GetInfoFor(TypeInformation.Of<TestClass[]>()),
    ];

    [Fact]
    public void TestProperties()
    {
        TypeInformation<TestClass> componentInfo = TypeInformation.Of<TestClass>();
        ObjectArrayTypeInfo<TestClass[], TestClass> info = ObjectArrayTypeInfo.GetInfoFor(componentInfo);

        Assert.False(info.IsBasicType);
        Assert.False(info.IsTupleType);
        Assert.False(info.IsKeyType);
        Assert.Equal(1, info.Arity);
        Assert.Equal(1, info.TotalFields);
        Assert.Equal(typeof(TestClass[]), info.TypeClass);
        Assert.Same(componentInfo, info.ComponentInfo);
        Assert.Equal($"ObjectArrayTypeInfo<{componentInfo}>", info.ToString());

        ObjectArrayTypeInfo<TestClass[], TestClass> sameInfo =
            ObjectArrayTypeInfo.GetInfoFor(TypeInformation.Of<TestClass>());
        Assert.Equal(info, sameInfo);
        Assert.Equal(info.GetHashCode(), sameInfo.GetHashCode());

        var config = new SerializerConfigImpl();
        Assert.Equal(
            new GenericArraySerializer<TestClass>(componentInfo.CreateSerializer(config)),
            (object)info.CreateSerializer(config));
    }

    [Fact]
    public void TestNull() =>
        Assert.Throws<ArgumentNullException>(() => ObjectArrayTypeInfo.GetInfoFor<TestClass>(null!));

    public class TestClass
    {
        public int Field;
    }
}
