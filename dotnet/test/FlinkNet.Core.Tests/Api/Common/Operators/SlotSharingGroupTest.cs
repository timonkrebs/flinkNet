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

using FlinkNet.Api.Common.Operators;
using FlinkNet.Configuration;
using Xunit;

namespace FlinkNet.Tests.Api.Common.Operators;

public class SlotSharingGroupTest
{
    [Fact]
    public void TestBuildSlotSharingGroupWithSpecificResource()
    {
        MemorySize heap = MemorySize.OfMebiBytes(100);
        MemorySize offHeap = MemorySize.OfMebiBytes(200);
        MemorySize managed = MemorySize.OfMebiBytes(300);
        SlotSharingGroup slotSharingGroup =
            SlotSharingGroup.NewBuilder("ssg")
                .SetCpuCores(1)
                .SetTaskHeapMemory(heap)
                .SetTaskOffHeapMemory(offHeap)
                .SetManagedMemory(managed)
                .SetExternalResource("gpu", 1)
                .Build();

        Assert.Equal("ssg", slotSharingGroup.Name);
        Assert.Equal(1.0, slotSharingGroup.CpuCores);
        Assert.Equal(heap, slotSharingGroup.TaskHeapMemory);
        Assert.Equal(offHeap, slotSharingGroup.TaskOffHeapMemory);
        Assert.Equal(managed, slotSharingGroup.ManagedMemory);
        Assert.Equal([KeyValuePair.Create("gpu", 1.0)], slotSharingGroup.ExternalResources);
    }

    [Fact]
    public void TestBuildSlotSharingGroupWithUnknownResource()
    {
        SlotSharingGroup slotSharingGroup = SlotSharingGroup.NewBuilder("ssg").Build();

        Assert.Equal("ssg", slotSharingGroup.Name);
        Assert.Null(slotSharingGroup.CpuCores);
        Assert.Null(slotSharingGroup.TaskHeapMemory);
        Assert.Null(slotSharingGroup.ManagedMemory);
        Assert.Null(slotSharingGroup.TaskOffHeapMemory);
        Assert.Empty(slotSharingGroup.ExternalResources);
    }

    [Fact]
    public void TestBuildSlotSharingGroupWithIllegalConfig()
    {
        SlotSharingGroup.Builder builder = SlotSharingGroup.NewBuilder("ssg").SetCpuCores(1);

        Assert.Throws<ArgumentException>(() => builder.SetTaskHeapMemory(MemorySize.Zero));
        Assert.Throws<ArgumentException>(() => builder.SetTaskHeapMemoryMB(0));
        Assert.Throws<ArgumentException>(() => builder.SetTaskHeapMemoryMB(-1));
        Assert.Throws<ArgumentException>(() => builder.SetTaskOffHeapMemoryMB(-1));
        Assert.Throws<ArgumentException>(() => builder.SetManagedMemoryMB(-1));
        Assert.Throws<ArgumentException>(() => builder.SetCpuCores(0));
        Assert.Throws<ArgumentException>(() => builder.SetCpuCores(-1));
        Assert.Throws<ArgumentException>(() => builder.SetCpuCores(double.NaN));
    }

    [Fact]
    public void TestBuildSlotSharingGroupWithoutAllRequiredConfig()
    {
        SlotSharingGroup.Builder[] builders =
        [
            SlotSharingGroup.NewBuilder("ssg").SetCpuCores(1).SetTaskOffHeapMemoryMB(10),
            SlotSharingGroup.NewBuilder("ssg").SetCpuCores(1),
            SlotSharingGroup.NewBuilder("ssg").SetTaskHeapMemoryMB(10),
            SlotSharingGroup.NewBuilder("ssg").SetTaskOffHeapMemoryMB(10),
            SlotSharingGroup.NewBuilder("ssg").SetManagedMemoryMB(10),
            SlotSharingGroup.NewBuilder("ssg").SetExternalResource("gpu", 1),
        ];

        Assert.All(builders, builder => Assert.Throws<ArgumentException>(builder.Build));
    }

    [Fact]
    public void TestNameIsRequired() =>
        Assert.Throws<ArgumentNullException>(() => SlotSharingGroup.NewBuilder(null!).Build());

    [Fact]
    public void TestMemoryIsZeroUnlessSpecified()
    {
        SlotSharingGroup group =
            SlotSharingGroup.NewBuilder("ssg").SetCpuCores(0.5).SetTaskHeapMemoryMB(1).Build();

        Assert.Equal(MemorySize.Zero, group.TaskOffHeapMemory);
        Assert.Equal(MemorySize.Zero, group.ManagedMemory);
    }

    /// <summary>The name has no influence on the equality, as in Java.</summary>
    [Fact]
    public void TestEquality()
    {
        SlotSharingGroup group = NewFullBuilder("ssg").Build();

        Assert.Equal(group, NewFullBuilder("other").Build());
        Assert.Equal(group.GetHashCode(), NewFullBuilder("other").Build().GetHashCode());
        Assert.NotEqual(group, NewFullBuilder("ssg").SetCpuCores(2).Build());
        Assert.NotEqual(group, NewFullBuilder("ssg").SetTaskHeapMemoryMB(1).Build());
        Assert.NotEqual(group, NewFullBuilder("ssg").SetTaskOffHeapMemoryMB(1).Build());
        Assert.NotEqual(group, NewFullBuilder("ssg").SetManagedMemoryMB(1).Build());
        Assert.NotEqual(group, NewFullBuilder("ssg").SetExternalResource("gpu", 2).Build());
        Assert.NotEqual(group, NewFullBuilder("ssg").SetExternalResource("fpga", 1).Build());
        Assert.NotEqual(group, SlotSharingGroup.NewBuilder("ssg").Build());
        Assert.False(group.Equals(null));
    }

    [Fact]
    public void TestBuilderDoesNotChangeBuiltGroup()
    {
        SlotSharingGroup.Builder builder = NewFullBuilder("ssg");
        SlotSharingGroup group = builder.Build();
        builder.SetExternalResource("fpga", 1);

        Assert.Equal(["gpu"], group.ExternalResources.Keys);
    }

    [Fact]
    public void TestFromSlotSharingGroupOfDataStreamV2()
    {
        FlinkNet.Api.Common.SlotSharingGroup.Builder builder =
            FlinkNet.Api.Common.SlotSharingGroup.NewBuilder("ssg").SetCpuCores(1).SetTaskHeapMemoryMB(100);
        SlotSharingGroup minimal = SlotSharingGroup.From(builder.Build());
        SlotSharingGroup full =
            SlotSharingGroup.From(
                builder
                    .SetTaskOffHeapMemoryMB(200)
                    .SetManagedMemoryMB(300)
                    .SetExternalResource("gpu", 1)
                    .Build());
        SlotSharingGroup unknown =
            SlotSharingGroup.From(FlinkNet.Api.Common.SlotSharingGroup.NewBuilder("other").Build());

        Assert.Equal("ssg", minimal.Name);
        Assert.Equal(
            SlotSharingGroup.NewBuilder("").SetCpuCores(1).SetTaskHeapMemoryMB(100).Build(), minimal);
        Assert.Equal(NewFullBuilder("").Build(), full);
        Assert.Equal("other", unknown.Name);
        Assert.Equal(SlotSharingGroup.NewBuilder("").Build(), unknown);
    }

    private static SlotSharingGroup.Builder NewFullBuilder(string name) =>
        SlotSharingGroup.NewBuilder(name)
            .SetCpuCores(1)
            .SetTaskHeapMemoryMB(100)
            .SetTaskOffHeapMemoryMB(200)
            .SetManagedMemoryMB(300)
            .SetExternalResource("gpu", 1);
}
