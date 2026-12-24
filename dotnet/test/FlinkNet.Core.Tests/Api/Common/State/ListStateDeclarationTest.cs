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
using Xunit;

namespace FlinkNet.Tests.Api.Common.State;

/// <summary>Tests for the <see cref="IListStateDeclaration{T}"/>.</summary>
public class ListStateDeclarationTest
{
    [Fact]
    public void TestListStateDeclarationName()
    {
        IListStateDeclaration<int> listStateDeclaration =
            StateDeclarations.ListStateBuilder("listState", TypeDescriptors.INT).Build();
        Assert.Equal("listState", listStateDeclaration.Name);
    }

    [Fact]
    public void TestListStateDeclarationDistribution()
    {
        IListStateDeclaration<int> listStateDefault =
            StateDeclarations.ListStateBuilder("listState", TypeDescriptors.INT).Build();
        Assert.Equal(RedistributionStrategy.Split, listStateDefault.RedistributionStrategy);
        Assert.Equal(RedistributionMode.None, listStateDefault.RedistributionMode);

        IListStateDeclaration<int> listStateCustomized =
            StateDeclarations.ListStateBuilder("listState", TypeDescriptors.INT)
                .RedistributeBy(RedistributionStrategy.Union)
                .RedistributeWithMode(RedistributionMode.Redistributable)
                .Build();
        Assert.Equal(RedistributionStrategy.Union, listStateCustomized.RedistributionStrategy);
        Assert.Equal(RedistributionMode.Redistributable, listStateCustomized.RedistributionMode);

        // a strategy is only useful with this mode
        IListStateDeclaration<int> listStateWithStrategy =
            StateDeclarations.ListStateBuilder("listState", TypeDescriptors.INT)
                .RedistributeBy(RedistributionStrategy.Split)
                .Build();
        Assert.Equal(RedistributionMode.Redistributable, listStateWithStrategy.RedistributionMode);

        IListStateDeclaration<int> listStateWithMode =
            StateDeclarations.ListStateBuilder("listState", TypeDescriptors.INT)
                .RedistributeWithMode(RedistributionMode.Identical)
                .Build();
        Assert.Equal(RedistributionMode.Identical, listStateWithMode.RedistributionMode);
    }

    [Fact]
    public void TestListStateDeclarationType()
    {
        IListStateDeclaration<int> listStateDeclaration =
            StateDeclarations.ListState("listState", TypeDescriptors.INT);
        Assert.Equal(TypeDescriptors.INT, listStateDeclaration.TypeDescriptor);
    }
}
