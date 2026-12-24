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

/// <summary>
/// Tests for <see cref="IMapStateDeclaration{TKey, TValue}"/> and
/// <see cref="IBroadcastStateDeclaration{TKey, TValue}"/>.
///
/// <para>PORT NOTE: Java's test calls <c>build()</c> of the builder, which is only visible within the
/// package.</para>
/// </summary>
public class MapStateDeclarationTest
{
    [Fact]
    public void TestMapStateDeclarationName()
    {
        IMapStateDeclaration<int, string> mapStateDeclaration =
            StateDeclarations.MapState("mapState", TypeDescriptors.INT, TypeDescriptors.STRING);
        Assert.Equal("mapState", mapStateDeclaration.Name);
    }

    [Fact]
    public void TestMapStateDeclarationType()
    {
        IMapStateDeclaration<int, string> mapStateDeclaration =
            StateDeclarations.MapState("mapState", TypeDescriptors.INT, TypeDescriptors.STRING);
        Assert.Equal(TypeDescriptors.INT, mapStateDeclaration.KeyTypeDescriptor);
        Assert.Equal(TypeDescriptors.STRING, mapStateDeclaration.ValueTypeDescriptor);
    }

    [Fact]
    public void TestMapStateDeclarationRedistribution()
    {
        IMapStateDeclaration<int, string> mapStateDeclaration =
            StateDeclarations.MapState("mapState", TypeDescriptors.INT, TypeDescriptors.STRING);
        Assert.Equal(RedistributionMode.None, mapStateDeclaration.RedistributionMode);
    }

    [Fact]
    public void TestBroadcastStateDeclaration()
    {
        IBroadcastStateDeclaration<int, string> broadcastState =
            StateDeclarations.MapStateBuilder("broadcastState", TypeDescriptors.INT, TypeDescriptors.STRING)
                .BuildBroadcast();
        Assert.Equal(RedistributionMode.Identical, broadcastState.RedistributionMode);
        Assert.Equal("broadcastState", broadcastState.Name);
        Assert.Equal(TypeDescriptors.INT, broadcastState.KeyTypeDescriptor);
        Assert.Equal(TypeDescriptors.STRING, broadcastState.ValueTypeDescriptor);
    }
}
