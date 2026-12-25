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
using FlinkNet.Api.TypeUtils;
using FlinkNet.Tests.Api.Common.TypeUtils;
using Xunit;

namespace FlinkNet.Tests.Api.TypeUtils;

public class MissingTypeInfoTest : TypeInformationTestBase
{
    private const string FunctionName = "foobar";
    private static readonly InvalidTypesException TestException = new("Test exception.");

    protected override TypeInformation[] GetTestData() =>
    [
        new MissingTypeInfo<int>(FunctionName, TestException),
        new MissingTypeInfo<int>("alt" + FunctionName, TestException),
        new MissingTypeInfo<int>(FunctionName, new InvalidTypesException("Test exception.")),
        new MissingTypeInfo<string>(FunctionName, TestException),
    ];

    /// <summary><c>TotalFields</c> is not meant to be called.</summary>
    [Fact]
    public override void TestGetTotalFields() =>
        Assert.All(
            GetTestData(), typeInfo => Assert.Throws<NotSupportedException>(() => typeInfo.TotalFields));

    [Fact]
    public void TestEquality()
    {
        var typeInfo = new MissingTypeInfo<int>(FunctionName, TestException);
        var sameTypeInfo = new MissingTypeInfo<int>(FunctionName, TestException);

        Assert.Equal(typeInfo, sameTypeInfo);
        Assert.Equal(typeInfo.GetHashCode(), sameTypeInfo.GetHashCode());
    }

    [Fact]
    public void TestCannotBeUsed()
    {
        var typeInfo = new MissingTypeInfo<int>(FunctionName, TestException);

        Assert.Throws<NotSupportedException>(() => typeInfo.IsBasicType);
        Assert.Throws<NotSupportedException>(() => typeInfo.IsTupleType);
        Assert.Throws<NotSupportedException>(() => typeInfo.Arity);
        Assert.Throws<NotSupportedException>(() => typeInfo.TypeClass);
        Assert.Throws<NotSupportedException>(() => typeInfo.IsKeyType);
        Assert.Throws<NotSupportedException>(() => typeInfo.CreateSerializer(new SerializerConfigImpl()));
    }

    [Fact]
    public void TestReason()
    {
        var typeInfo = new MissingTypeInfo<int>(FunctionName, TestException);

        Assert.Equal(FunctionName, typeInfo.FunctionName);
        Assert.Same(TestException, typeInfo.TypeException);
        Assert.Equal("MissingTypeInfo<foobar, Test exception.>", typeInfo.ToString());
        Assert.Equal(
            "MissingTypeInfo<foobar, An unknown error occurred.>",
            new MissingTypeInfo<int>(FunctionName).ToString());
    }
}
