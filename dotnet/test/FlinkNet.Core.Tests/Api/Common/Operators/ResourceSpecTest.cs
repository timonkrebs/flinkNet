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
using FlinkNet.Api.Common.Resources;
using FlinkNet.Configuration;
using Xunit;

namespace FlinkNet.Tests.Api.Common.Operators;

/// <summary>
/// Tests for ResourceSpec class, including its all public api: LessThanOrEqual, Equals, GetHashCode and
/// Merge.
///
/// <para>PORT NOTE: Java also tests Java serialization, which the port does not have.</para>
/// </summary>
public class ResourceSpecTest
{
    [Fact]
    public void TestLessThanOrEqualWhenBothSpecified()
    {
        ResourceSpec rs1 = ResourceSpec.NewBuilder(1.0, 100).Build();
        ResourceSpec rs2 = ResourceSpec.NewBuilder(1.0, 100).Build();
        Assert.True(rs1.LessThanOrEqual(rs2));
        Assert.True(rs2.LessThanOrEqual(rs1));

        ResourceSpec rs3 = WithGpus(1.1);
        Assert.True(rs1.LessThanOrEqual(rs3));
        Assert.False(rs3.LessThanOrEqual(rs1));

        ResourceSpec rs4 = WithGpus(2.2);
        Assert.False(rs4.LessThanOrEqual(rs3));
        Assert.True(rs3.LessThanOrEqual(rs4));
    }

    [Fact]
    public void TestLessThanOrEqualComparesAllResources()
    {
        ResourceSpec spec = NewFullBuilder().Build();

        Assert.True(spec.LessThanOrEqual(spec));
        ResourceSpec[] larger =
        [
            NewFullBuilder().SetCpuCores(1.1).Build(),
            NewFullBuilder().SetTaskHeapMemoryMB(101).Build(),
            NewFullBuilder().SetTaskOffHeapMemoryMB(201).Build(),
            NewFullBuilder().SetManagedMemoryMB(301).Build(),
            NewFullBuilder().SetExtendedResource(new ExternalResource("gpu", 5)).Build(),
            NewFullBuilder().SetExtendedResource(new ExternalResource("fpga", 1)).Build(),
        ];
        Assert.All(larger, other => Assert.True(spec.LessThanOrEqual(other)));
        Assert.All(larger, other => Assert.False(other.LessThanOrEqual(spec)));
    }

    [Fact]
    public void TestLessThanOrEqualWhenBothUnknown() =>
        Assert.True(ResourceSpec.Unknown.LessThanOrEqual(ResourceSpec.Unknown));

    [Fact]
    public void TestLessThanOrEqualWhenUnknownWithSpecified() =>
        Assert.Throws<ArgumentException>(
            () => ResourceSpec.Unknown.LessThanOrEqual(ResourceSpec.NewBuilder(1.0, 100).Build()));

    [Fact]
    public void TestLessThanOrEqualWhenSpecifiedWithUnknown() =>
        Assert.Throws<ArgumentException>(
            () => ResourceSpec.NewBuilder(1.0, 100).Build().LessThanOrEqual(ResourceSpec.Unknown));

    [Fact]
    public void TestEquals()
    {
        ResourceSpec rs1 = ResourceSpec.NewBuilder(1.0, 100).Build();
        ResourceSpec rs2 = ResourceSpec.NewBuilder(1.0, 100).Build();
        Assert.Equal(rs1, rs2);
        Assert.Equal(rs2, rs1);

        ResourceSpec rs3 = WithGpus(2.2);
        ResourceSpec rs4 = WithGpus(1);
        Assert.NotEqual(rs3, rs4);

        ResourceSpec rs5 = WithGpus(2.2);
        Assert.Equal(rs3, rs5);
        Assert.NotEqual(rs1, rs3);
    }

    [Fact]
    public void TestEqualsComparesAllResources()
    {
        ResourceSpec spec = NewFullBuilder().Build();

        Assert.Equal(spec, NewFullBuilder().Build());
        Assert.NotEqual(spec, NewFullBuilder().SetCpuCores(2).Build());
        Assert.NotEqual(spec, NewFullBuilder().SetTaskHeapMemoryMB(1).Build());
        Assert.NotEqual(spec, NewFullBuilder().SetTaskOffHeapMemoryMB(1).Build());
        Assert.NotEqual(spec, NewFullBuilder().SetManagedMemoryMB(1).Build());
        Assert.NotEqual(spec, ResourceSpec.Unknown);
        Assert.False(spec.Equals(null));
    }

    [Fact]
    public void TestHashCode()
    {
        ResourceSpec rs1 = ResourceSpec.NewBuilder(1.0, 100).Build();
        ResourceSpec rs2 = ResourceSpec.NewBuilder(1.0, 100).Build();
        Assert.Equal(rs1.GetHashCode(), rs2.GetHashCode());

        ResourceSpec rs3 = WithGpus(2.2);
        ResourceSpec rs4 = WithGpus(1);
        Assert.NotEqual(rs3.GetHashCode(), rs4.GetHashCode());

        ResourceSpec rs5 = WithGpus(2.2);
        Assert.Equal(rs3.GetHashCode(), rs5.GetHashCode());
    }

    [Fact]
    public void TestMerge()
    {
        ResourceSpec rs1 = WithGpus(1.1);
        ResourceSpec rs2 = ResourceSpec.NewBuilder(1.0, 100).Build();

        ResourceSpec rs3 = rs1.Merge(rs2);
        Assert.Equal(new CpuResource(2.0), rs3.CpuCores);
        Assert.Equal(200, rs3.TaskHeapMemory.MebiBytes);
        Assert.Equal(new ExternalResource("gpu", 1.1), rs3.GetExtendedResource("gpu"));

        ResourceSpec rs4 = rs1.Merge(rs3);
        Assert.Equal(new ExternalResource("gpu", 2.2), rs4.GetExtendedResource("gpu"));
    }

    [Fact]
    public void TestMergeAddsAllResources()
    {
        ResourceSpec merged = NewFullBuilder().Build().Merge(
            ResourceSpec.NewBuilder(0.5, 1)
                .SetTaskOffHeapMemoryMB(2)
                .SetManagedMemoryMB(3)
                .SetExtendedResource(new ExternalResource("fpga", 1))
                .Build());

        Assert.Equal(
            ResourceSpec.NewBuilder(1.5, 101)
                .SetTaskOffHeapMemoryMB(202)
                .SetManagedMemoryMB(303)
                .SetExtendedResources([new ExternalResource("fpga", 1), new ExternalResource("gpu", 4)])
                .Build(),
            merged);
    }

    [Fact]
    public void TestMergeThisUnknown() =>
        Assert.Equal(ResourceSpec.Unknown, ResourceSpec.Unknown.Merge(WithGpus(1.1)));

    [Fact]
    public void TestMergeOtherUnknown() =>
        Assert.Equal(ResourceSpec.Unknown, WithGpus(1.1).Merge(ResourceSpec.Unknown));

    [Fact]
    public void TestMergeBothUnknown() =>
        Assert.Equal(ResourceSpec.Unknown, ResourceSpec.Unknown.Merge(ResourceSpec.Unknown));

    [Fact]
    public void TestSubtract()
    {
        ResourceSpec rs1 = WithGpus(1.1);
        ResourceSpec rs2 =
            ResourceSpec.NewBuilder(0.2, 100).SetExtendedResource(new ExternalResource("gpu", 0.5)).Build();

        ResourceSpec subtracted = rs1.Subtract(rs2);
        Assert.Equal(new CpuResource(0.8), subtracted.CpuCores);
        Assert.Equal(0, subtracted.TaskHeapMemory.MebiBytes);
        Assert.Equal(new ExternalResource("gpu", 0.6), subtracted.GetExtendedResource("gpu"));
    }

    [Fact]
    public void TestSubtractAllResources()
    {
        ResourceSpec spec = NewFullBuilder().SetExtendedResource(new ExternalResource("fpga", 1)).Build();

        ResourceSpec subtracted = spec.Subtract(
            ResourceSpec.NewBuilder(0.75, 10)
                .SetTaskOffHeapMemoryMB(20)
                .SetManagedMemoryMB(30)
                .SetExtendedResource(new ExternalResource("gpu", 3))
                .Build());

        Assert.Equal(
            ResourceSpec.NewBuilder(0.25, 90)
                .SetTaskOffHeapMemoryMB(180)
                .SetManagedMemoryMB(270)
                .SetExtendedResources([new ExternalResource("gpu", 1), new ExternalResource("fpga", 1)])
                .Build(),
            subtracted);
        Assert.Equal(ResourceSpec.Zero, spec.Subtract(spec));
    }

    [Fact]
    public void TestSubtractOtherHasLargerResources()
    {
        ResourceSpec rs1 = ResourceSpec.NewBuilder(1.0, 100).Build();
        ResourceSpec rs2 = ResourceSpec.NewBuilder(0.2, 200).Build();

        Assert.Throws<ArgumentException>(() => rs1.Subtract(rs2));
        Assert.Throws<ArgumentException>(() => rs1.Subtract(WithGpus(1)));
    }

    [Fact]
    public void TestSubtractThisUnknown() =>
        Assert.Equal(ResourceSpec.Unknown, ResourceSpec.Unknown.Subtract(WithGpus(0.5)));

    [Fact]
    public void TestSubtractOtherUnknown() =>
        Assert.Equal(ResourceSpec.Unknown, WithGpus(1.1).Subtract(ResourceSpec.Unknown));

    [Fact]
    public void TestNullIsRejected()
    {
        ResourceSpec spec = WithGpus(1);

        Assert.Throws<ArgumentNullException>(() => spec.Merge(null!));
        Assert.Throws<ArgumentNullException>(() => spec.Subtract(null!));
        Assert.Throws<ArgumentNullException>(() => spec.LessThanOrEqual(null!));
        Assert.Throws<ArgumentNullException>(() => ResourceSpec.NewBuilder(1, null!));
        Assert.Throws<ArgumentNullException>(() => NewFullBuilder().SetTaskHeapMemory(null!));
        Assert.Throws<ArgumentNullException>(() => NewFullBuilder().SetTaskOffHeapMemory(null!));
        Assert.Throws<ArgumentNullException>(() => NewFullBuilder().SetManagedMemory(null!));
    }

    [Fact]
    public void TestZeroExtendedResourceFromConstructor() => Assert.Empty(WithGpus(0).ExtendedResources);

    [Fact]
    public void TestZeroExtendedResourceFromSubtract()
    {
        ResourceSpec resourceSpec = WithGpus(1.0);

        Assert.Empty(resourceSpec.Subtract(resourceSpec).ExtendedResources);
    }

    [Fact]
    public void TestMemory()
    {
        ResourceSpec spec = NewFullBuilder().Build();

        Assert.Equal(new MemorySize(100 * 1024 * 1024), spec.TaskHeapMemory);
        Assert.Equal(new MemorySize(200 * 1024 * 1024), spec.TaskOffHeapMemory);
        Assert.Equal(new MemorySize(300 * 1024 * 1024), spec.ManagedMemory);
    }

    [Fact]
    public void TestExtendedResources()
    {
        ResourceSpec spec = NewFullBuilder().Build();

        Assert.Equal([KeyValuePair.Create("gpu", new ExternalResource("gpu", 4))], spec.ExtendedResources);
        Assert.Null(spec.GetExtendedResource("fpga"));
    }

    [Fact]
    public void TestSetExtendedResources()
    {
        ResourceSpec.Builder builder =
            NewFullBuilder().SetExtendedResources([new ExternalResource("fpga", 1)]);
        ResourceSpec spec = builder.Build();
        builder.SetExtendedResource(new ExternalResource("tpu", 1));

        Assert.Equal(["fpga"], spec.ExtendedResources.Keys);
        Assert.Equal(["fpga", "tpu"], builder.Build().ExtendedResources.Keys.Order());
        ExternalResource[] duplicates = [new("gpu", 1), new("gpu", 2)];
        Assert.Throws<ArgumentException>(() => builder.SetExtendedResources(duplicates));
    }

    [Fact]
    public void TestUnknownHasNoValues()
    {
        Assert.Same(ResourceSpec.Unknown, ResourceSpec.Default);
        Assert.Throws<NotSupportedException>(() => ResourceSpec.Unknown.CpuCores);
        Assert.Throws<NotSupportedException>(() => ResourceSpec.Unknown.TaskHeapMemory);
        Assert.Throws<NotSupportedException>(() => ResourceSpec.Unknown.TaskOffHeapMemory);
        Assert.Throws<NotSupportedException>(() => ResourceSpec.Unknown.ManagedMemory);
        Assert.Throws<NotSupportedException>(() => ResourceSpec.Unknown.ExtendedResources);
        Assert.Throws<NotSupportedException>(() => ResourceSpec.Unknown.GetExtendedResource("gpu"));
    }

    [Fact]
    public void TestBuildWithoutCpuCoresOrMemory()
    {
        Assert.Throws<ArgumentException>(() => NewFullBuilder().SetCpuCores(0).Build());
        Assert.Throws<ArgumentException>(() => NewFullBuilder().SetTaskHeapMemory(MemorySize.Zero).Build());
    }

    [Fact]
    public void TestToString()
    {
        Assert.Equal("ResourceSpec{UNKNOWN}", ResourceSpec.Unknown.ToString());
        Assert.Equal(
            "ResourceSpec{cpuCores=1.5, taskHeapMemory=100.000mb (104857600 bytes), "
                + "taskOffHeapMemory=0 bytes, managedMemory=0 bytes}",
            ResourceSpec.NewBuilder(1.5, 100).Build().ToString());
    }

    /// <summary>PORT NOTE: Java prints <c>cpuCores=1E+1</c> and <c>gpu=2E+1</c>.</summary>
    [Fact]
    public void TestToStringWithoutExponent() =>
        Assert.Equal(
            "ResourceSpec{cpuCores=10, taskHeapMemory=1 bytes, taskOffHeapMemory=2 bytes, "
                + "managedMemory=3 bytes, gpu=20}",
            ResourceSpec.NewBuilder(10, new MemorySize(1))
                .SetTaskOffHeapMemory(new MemorySize(2))
                .SetManagedMemory(new MemorySize(3))
                .SetExtendedResource(new ExternalResource("gpu", 20))
                .Build()
                .ToString());

    private static ResourceSpec WithGpus(double gpus) =>
        ResourceSpec.NewBuilder(1.0, 100).SetExtendedResource(new ExternalResource("gpu", gpus)).Build();

    private static ResourceSpec.Builder NewFullBuilder() =>
        ResourceSpec.NewBuilder(1.0, 100)
            .SetTaskOffHeapMemoryMB(200)
            .SetManagedMemoryMB(300)
            .SetExtendedResource(new ExternalResource("gpu", 4));
}
