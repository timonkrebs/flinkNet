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
/// Tests for the <see cref="IAggregatingStateDeclaration{TIn, TAcc, TOut}"/>.
///
/// <para>PORT NOTE: Java's test calls <c>build()</c> of the builder, which is only visible within the
/// package.</para>
/// </summary>
public class AggregatingStateDeclarationTest
{
    private static readonly TestAggregateFunction AggregateFunction = new();

    private static readonly IAggregatingStateDeclaration<int, int, int> AggregatingStateDeclaration =
        StateDeclarations.AggregatingState("aggregatingState", TypeDescriptors.INT, AggregateFunction);

    [Fact]
    public void TestAggregatingStateDeclarationName() =>
        Assert.Equal("aggregatingState", AggregatingStateDeclaration.Name);

    [Fact]
    public void TestAggregatingStateDeclarationFunc() =>
        Assert.Same(AggregateFunction, AggregatingStateDeclaration.AggregateFunction);

    [Fact]
    public void TestAggregatingStateDeclarationType() =>
        Assert.Equal(TypeDescriptors.INT, AggregatingStateDeclaration.TypeDescriptor);

    [Fact]
    public void TestAggregatingStateDeclarationDist() =>
        Assert.Equal(RedistributionMode.None, AggregatingStateDeclaration.RedistributionMode);

    private sealed class TestAggregateFunction : IAggregateFunction<int, int, int>
    {
        public int CreateAccumulator() => 0;

        public int Add(int value, int accumulator) => 0;

        public int GetResult(int accumulator) => 0;

        public int Merge(int a, int b) => 0;
    }
}
