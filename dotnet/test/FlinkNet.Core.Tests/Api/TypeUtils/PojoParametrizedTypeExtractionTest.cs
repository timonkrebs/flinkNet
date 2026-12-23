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

using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.TypeUtils;
using Xunit;

namespace FlinkNet.Tests.Api.TypeUtils;

/// <summary>Tests concerning type extraction of Parametrized Pojo and its superclasses.</summary>
public class PojoParametrizedTypeExtractionTest
{
    [Fact]
    public void TestDirectlyCreateTypeInfo()
    {
        var nestedTypeInfo = new PojoTypeInfo<Pojo>(
        [
            new PojoField(typeof(Pojo).GetField("Digits")!, BasicTypeInfo.IntTypeInfo),
            new PojoField(typeof(Pojo).GetField("Letters")!, BasicTypeInfo.StringTypeInfo),
        ]);
        var expected = new PojoTypeInfo<ParameterizedParentImpl>(
        [
            new PojoField(
                typeof(ParameterizedParentImpl).GetField("Precise")!, BasicTypeInfo.DoubleTypeInfo),
            new PojoField(typeof(ParameterizedParentImpl).GetField("PojoField")!, nestedTypeInfo),
        ]);

        Assert.Equal(expected, TypeExtractor.CreateTypeInfo<ParameterizedParentImpl>());
    }

    /// <summary>Representation of Pojo class with 2 fields.</summary>
    public class Pojo
    {
        public int Digits;
        public string? Letters;
    }

    /// <summary>Representation of class which is parametrized by some pojo.</summary>
    public class ParameterizedParent<T>
    {
        public T? PojoField;
    }

    /// <summary>Implementation of ParametrizedParent parametrized by Pojo.</summary>
    public class ParameterizedParentImpl : ParameterizedParent<Pojo>
    {
        public double Precise;
    }
}
