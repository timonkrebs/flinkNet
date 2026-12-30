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

using System.Runtime.Serialization;

namespace FlinkNet.Runtime.State;

/// <summary>
/// The modes that determine how an operator state is assigned to tasks during restore.
///
/// <para>In Java, this is <c>OperatorStateHandle.Mode</c>.</para>
/// </summary>
public enum OperatorStateMode
{
    /// <summary>The operator state partitions in the state handle are split and distributed to one task
    /// each.</summary>
    [EnumMember(Value = "SPLIT_DISTRIBUTE")]
    SplitDistribute,

    /// <summary>The operator state partitions are UNION-ed upon restoring and sent to all tasks.</summary>
    [EnumMember(Value = "UNION")]
    Union,

    /// <summary>The operator states are identical, as the state is produced from a broadcast
    /// stream.</summary>
    [EnumMember(Value = "BROADCAST")]
    Broadcast,
}
