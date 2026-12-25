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

namespace FlinkNet.Api.Common.Operators.Util;

// inside the namespace, so that it hides the namespace FlinkNet.Api.Common.ExternalResource
using ExternalResource = FlinkNet.Api.Common.Resources.ExternalResource;

/// <summary>Utils for <see cref="SlotSharingGroup"/>.</summary>
public static class SlotSharingGroupUtils
{
    /// <summary>Returns the resources of the group, or <see cref="ResourceSpec.Unknown"/> if it does not
    /// specify them.</summary>
    public static ResourceSpec ExtractResourceSpec(SlotSharingGroup slotSharingGroup)
    {
        if (slotSharingGroup.CpuCores is not double cpuCores)
        {
            return ResourceSpec.Unknown;
        }

        // a group with CPU cores also specifies the memory
        return ResourceSpec.NewBuilder(cpuCores, slotSharingGroup.TaskHeapMemory!)
            .SetTaskOffHeapMemory(slotSharingGroup.TaskOffHeapMemory!)
            .SetManagedMemory(slotSharingGroup.ManagedMemory!)
            .SetExtendedResources(
                slotSharingGroup.ExternalResources.Select(
                    entry => new ExternalResource(entry.Key, entry.Value)))
            .Build();
    }
}
