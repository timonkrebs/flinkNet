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

using FlinkNet.Util;

namespace FlinkNet.Runtime.ClusterFramework.Types;

/// <summary>
/// Unique identifier for a physical slot allocated by a JobManager via the ResourceManager from a
/// TaskManager. The ID is assigned once the JobManager (or its SlotPool) first requests the slot and is
/// constant across retries.
///
/// <para>This ID is used by the TaskManager and ResourceManager to track and synchronize which slots are
/// allocated to which JobManager and which are free.</para>
///
/// <para>In contrast to this AllocationID, the <c>SlotRequestId</c> is used when a task requests a logical
/// slot from the SlotPool. Multiple logical slot requests can map to one physical slot request (due to slot
/// sharing).</para>
/// </summary>
public class AllocationID : AbstractID
{
    /// <summary>Constructs a new random AllocationID.</summary>
    public AllocationID()
    {
    }

    /// <summary>Constructs a new AllocationID with the given parts.</summary>
    /// <param name="lowerPart">the lower bytes of the ID</param>
    /// <param name="upperPart">the higher bytes of the ID</param>
    public AllocationID(long lowerPart, long upperPart)
        : base(lowerPart, upperPart)
    {
    }

    private AllocationID(byte[] bytes)
        : base(bytes)
    {
    }

    public static AllocationID FromHexString(string hexString) =>
        new(StringUtils.HexStringToByte(hexString));
}
