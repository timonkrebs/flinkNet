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
using FlinkNet.Api.Common.State;
using FlinkNet.Api.Common.TypeInfo;
using Xunit;

namespace FlinkNet.Tests.Api.Common.State;

/// <summary>
/// Tests for the <see cref="IReducingStateDeclaration{T}"/>.
///
/// <para>PORT NOTE: Java's test calls <c>build()</c> of the builder, which is only visible within the
/// package.</para>
/// </summary>
public class ReducingStateDeclarationTest
{
    private static readonly SumFunction Sum = new();

    [Fact]
    public void TestReducingStateDeclarationName()
    {
        IReducingStateDeclaration<int> reducingStateDeclaration =
            StateDeclarations.ReducingState("reducingState", TypeDescriptors.INT, Sum);
        Assert.Equal("reducingState", reducingStateDeclaration.Name);
        Assert.Same(Sum, reducingStateDeclaration.ReduceFunction);
    }

    [Fact]
    public void TestReducingStateDeclarationType()
    {
        IReducingStateDeclaration<int> reducingStateDeclaration =
            StateDeclarations.ReducingState("reducingState", TypeDescriptors.INT, Sum);
        Assert.Equal(TypeDescriptors.INT, reducingStateDeclaration.TypeDescriptor);
    }

    [Fact]
    public void TestReducingStateDeclarationRedistribution()
    {
        IReducingStateDeclaration<int> reducingStateDeclaration =
            StateDeclarations.ReducingState("reducingState", TypeDescriptors.INT, Sum);
        Assert.Equal(RedistributionMode.None, reducingStateDeclaration.RedistributionMode);
    }

    private sealed class SumFunction : IReduceFunction<int>
    {
        public int Reduce(int value1, int value2) => value1 + value2;
    }
}
