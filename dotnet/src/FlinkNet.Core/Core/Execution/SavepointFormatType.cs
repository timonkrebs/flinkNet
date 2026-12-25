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

/// <summary>Describes the binary format in which a savepoint should be taken.</summary>
/// <seealso cref="SavepointFormatTypes.Default"/>
[PublicEvolving]
public enum SavepointFormatType
{
    /// <summary>A canonical, common for all state backends format. It lets users switch state
    /// backends.</summary>
    [EnumDescription(
        "A canonical, common for all state backends format. It lets you switch state backends.")]
    Canonical,

    /// <summary>A format specific for the chosen state backend, in its native binary format. Might be faster
    /// to take and restore from than the canonical one.</summary>
    [EnumDescription(
        "A format specific for the chosen state backend, in its native binary format. Might be faster to "
            + "take and restore from than the canonical one.")]
    Native,
}

/// <summary>The default of <see cref="SavepointFormatType"/>.</summary>
[PublicEvolving]
public static class SavepointFormatTypes
{
    /// <summary>The format that is used if none is specified.</summary>
    public const SavepointFormatType Default = SavepointFormatType.Canonical;
}
