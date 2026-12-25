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
using FlinkNet.Annotations;
using FlinkNet.Configuration;

namespace FlinkNet.Core.Execution;

/// <summary>
/// Defines state files ownership when Flink restore from a given savepoint or retained checkpoint.
/// </summary>
/// <seealso cref="RecoveryClaimModes.Default"/>
[PublicEvolving]
public enum RecoveryClaimMode
{
    /// <summary>Flink will take ownership of the given snapshot. It will clean the snapshot once it is
    /// subsumed by newer ones.</summary>
    [EnumMember(Value = "CLAIM")]
    [EnumDescription(
        "Flink will take ownership of the given snapshot. It will clean the snapshot once it is subsumed by "
            + "newer ones.")]
    Claim,

    /// <summary>Flink will not claim ownership of the snapshot files. However it will make sure it does not
    /// depend on any artefacts from the restored snapshot.</summary>
    [EnumMember(Value = "NO_CLAIM")]
    [EnumDescription(
        "Flink will not claim ownership of the snapshot files. However it will make sure it does not depend "
            + "on any artefacts from the restored snapshot. In order to do that, Flink will take the first "
            + "checkpoint as a full one, which means it might reupload/duplicate files that are part of the "
            + "restored checkpoint.")]
    NoClaim,

    /// <summary>This is the mode in which Flink worked until 1.15. It will not claim ownership of the
    /// snapshot and will not delete the files. However, it can directly depend on the existence of the files
    /// of the restored checkpoint.</summary>
    [EnumMember(Value = "LEGACY")]
    [EnumDescription(
        "This is the mode in which Flink worked until 1.15. It will not claim ownership of the snapshot and "
            + "will not delete the files. However, it can directly depend on the existence of the files of "
            + "the restored checkpoint. It might not be safe to delete checkpoints that were restored in "
            + "legacy mode. This mode is deprecated, please use CLAIM or NO_CLAIM mode to get a clear state "
            + "file ownership.")]
    [Obsolete("Use Claim or NoClaim to get a clear state file ownership.")]
    Legacy,
}

/// <summary>The default of <see cref="RecoveryClaimMode"/>.</summary>
[PublicEvolving]
public static class RecoveryClaimModes
{
    /// <summary>The mode that is used if none is specified.</summary>
    public const RecoveryClaimMode Default = RecoveryClaimMode.NoClaim;
}
