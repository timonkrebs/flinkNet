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

using FlinkNet.Annotations;
using FlinkNet.Configuration;

namespace FlinkNet.Core.Execution;

/// <summary>Describes the type in which a checkpoint should be taken.</summary>
/// <seealso cref="CheckpointTypes.Default"/>
[PublicEvolving]
public enum CheckpointType
{
    /// <summary>The checkpoint type derived from the job config.</summary>
    [EnumDescription("The checkpoint type derived from the job config")]
    Configured,

    /// <summary>A checkpoint type that checkpoints the entire state, common for all state
    /// backends.</summary>
    [EnumDescription(
        "A checkpoint type that checkpoints the entire state, common for all state backends.")]
    Full,

    /// <summary>A checkpoint type that checkpoints only the difference between snapshots, specific for
    /// certain state backend.</summary>
    [EnumDescription(
        "A checkpoint type that checkpoints only the difference between snapshots, specific for certain "
            + "state backend.")]
    Incremental,
}

/// <summary>The default of <see cref="CheckpointType"/>.</summary>
[PublicEvolving]
public static class CheckpointTypes
{
    /// <summary>The type that is used if none is specified.</summary>
    public const CheckpointType Default = CheckpointType.Configured;
}
