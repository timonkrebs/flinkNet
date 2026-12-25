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
using FlinkNet.Api.Common.Operators.Util;
using FlinkNet.Api.Common.Resources;
using Xunit;

namespace FlinkNet.Tests.Api.Common.Operators.Util;

public class SlotSharingGroupUtilsTest
{
    [Fact]
    public void TestConvertToResourceSpec()
    {
        var gpu = new ExternalResource("gpu", 1);
        ResourceSpec resourceSpec =
            ResourceSpec.NewBuilder(1.0, 100)
                .SetManagedMemoryMB(200)
                .SetTaskOffHeapMemoryMB(300)
                .SetExtendedResource(gpu)
                .Build();
        SlotSharingGroup slotSharingGroup1 =
            SlotSharingGroup.NewBuilder("ssg")
                .SetCpuCores((double)resourceSpec.CpuCores.Value)
                .SetTaskHeapMemory(resourceSpec.TaskHeapMemory)
                .SetTaskOffHeapMemory(resourceSpec.TaskOffHeapMemory)
                .SetManagedMemory(resourceSpec.ManagedMemory)
                .SetExternalResource(gpu.Name, (double)gpu.Value)
                .Build();
        SlotSharingGroup slotSharingGroup2 = SlotSharingGroup.NewBuilder("ssg").Build();

        Assert.Equal(resourceSpec, SlotSharingGroupUtils.ExtractResourceSpec(slotSharingGroup1));
        Assert.Same(ResourceSpec.Unknown, SlotSharingGroupUtils.ExtractResourceSpec(slotSharingGroup2));
    }

    [Fact]
    public void TestNegativeExternalResource()
    {
        SlotSharingGroup group =
            SlotSharingGroup.NewBuilder("ssg")
                .SetCpuCores(1)
                .SetTaskHeapMemoryMB(1)
                .SetExternalResource("gpu", -1)
                .Build();

        Assert.Throws<ArgumentException>(() => SlotSharingGroupUtils.ExtractResourceSpec(group));
    }
}
