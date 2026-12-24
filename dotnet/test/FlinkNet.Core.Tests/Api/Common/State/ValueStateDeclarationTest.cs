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

using FlinkNet.Api.Common.State;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Types;
using Xunit;

namespace FlinkNet.Tests.Api.Common.State;

/// <summary>Tests for the <see cref="IValueStateDeclaration{T}"/>.</summary>
public class ValueStateDeclarationTest
{
    private static readonly ITypeDescriptor<BooleanValue> BooleanValueDescriptor =
        TypeDescriptors.Value(new BooleanValueDescriptorImpl());

    private static readonly IValueStateDeclaration<BooleanValue> ValueStateDeclaration =
        StateDeclarations.ValueState("valueState", BooleanValueDescriptor);

    [Fact]
    public void TestValueStateDeclarationName() => Assert.Equal("valueState", ValueStateDeclaration.Name);

    [Fact]
    public void TestValueStateDeclarationDistribution() =>
        Assert.Equal(RedistributionMode.None, ValueStateDeclaration.RedistributionMode);

    [Fact]
    public void TestValueStateDeclarationType() =>
        Assert.Equal(BooleanValueDescriptor, ValueStateDeclaration.TypeDescriptor);

    /// <summary>Java passes the lambda <c>() -> BooleanValue.class</c>.</summary>
    private sealed class BooleanValueDescriptorImpl : ITypeDescriptor<BooleanValue>
    {
        public Type TypeClass => typeof(BooleanValue);
    }
}
