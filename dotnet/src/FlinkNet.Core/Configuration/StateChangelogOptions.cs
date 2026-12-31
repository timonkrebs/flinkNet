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
using FlinkNet.Annotations.Docs;
using FlinkNet.Api.Common;

namespace FlinkNet.Configuration;

/// <summary>
/// A collection of all configuration options that relate to changelog.
///
/// <para>PORT NOTE: only the options that <see cref="ExecutionConfig"/> and the loader of state backends read
/// are ported so far; the others follow with the code that reads them.</para>
/// </summary>
[PublicEvolving]
public static class StateChangelogOptions
{
    [Documentation.Section(Documentation.Sections.StateChangelog)]
    public static readonly ConfigOption<bool> PeriodicMaterializationEnabled =
        ConfigOptions.Key("state.changelog.periodic-materialize.enabled")
            .BooleanType()
            .DefaultValue(true)
            .WithDeprecatedKeys("state.backend.changelog.periodic-materialize.enabled")
            .WithDescription(
                "Defines whether to enable periodic materialization, "
                    + "all changelogs will not be truncated which may increase the space of checkpoint if disabled");

    [Documentation.Section(Documentation.Sections.StateChangelog)]
    public static readonly ConfigOption<TimeSpan> PeriodicMaterializationInterval =
        ConfigOptions.Key("state.changelog.periodic-materialize.interval")
            .DurationType()
            .DefaultValue(TimeSpan.FromMinutes(10))
            .WithDeprecatedKeys("state.backend.changelog.periodic-materialize.interval")
            .WithDescription(
                "Defines the interval in milliseconds to perform "
                    + "periodic materialization for state backend. "
                    + "It only takes effect when "
                    + PeriodicMaterializationEnabled.Key
                    + " is true");

    [Documentation.Section(Documentation.Sections.StateChangelog)]
    public static readonly ConfigOption<int> MaterializationMaxFailuresAllowed =
        ConfigOptions.Key("state.changelog.max-failures-allowed")
            .IntType()
            .DefaultValue(3)
            .WithDeprecatedKeys("state.backend.changelog.max-failures-allowed")
            .WithDescription("Max number of consecutive materialization failures allowed.");

    /// <summary>Whether to enable state change log.</summary>
    [Documentation.Section(Documentation.Sections.StateChangelog)]
    public static readonly ConfigOption<bool> EnableStateChangeLog =
        ConfigOptions.Key("state.changelog.enabled")
            .BooleanType()
            .DefaultValue(false)
            .WithDeprecatedKeys("state.backend.changelog.enabled")
            .WithDescription(
                "Whether to enable state backend to write state changes to StateChangelog. If this config is "
                    + "not set explicitly, it means no preference for enabling the change log, and the value "
                    + "in lower config level will take effect. The default value 'false' here means if no "
                    + "value set (job or cluster), the change log will not be enabled.");
}
