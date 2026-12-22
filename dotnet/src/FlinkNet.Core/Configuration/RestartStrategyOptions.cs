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
using FlinkNet.Api.Common;
using static FlinkNet.Configuration.Description.LinkElement;
using static FlinkNet.Configuration.Description.TextElement;
using DescriptionDoc = FlinkNet.Configuration.Description.Description;

namespace FlinkNet.Configuration;

/// <summary>
/// Config options for restart strategies.
///
/// <para>PORT NOTE: only the option that <see cref="ExecutionConfig"/> reads is ported so far. The
/// options of the single strategies and Java's internal <c>RestartStrategyType</c> follow with the
/// restart strategies; until then their settings are passed on as plain strings.</para>
/// </summary>
[PublicEvolving]
public static class RestartStrategyOptions
{
    [Internal]
    public const string RestartStrategyConfigPrefix = "restart-strategy";

    public static readonly ConfigOption<string> RestartStrategy =
        ConfigOptions.Key(RestartStrategyConfigPrefix + ".type")
            .StringType()
            .NoDefaultValue()
            .WithDeprecatedKeys(RestartStrategyConfigPrefix)
            .WithDescription(
                DescriptionDoc.Builder()
                    .Text("Defines the restart strategy to use in case of job failures.")
                    .LineBreak()
                    .Text("Accepted values are:")
                    .List(
                        Text(
                            "%s, %s, %s: No restart strategy.",
                            Code("disable"),
                            Code("none"),
                            Code("off")),
                        Text(
                            "%s, %s: Fixed delay restart strategy. More details can be found %s.",
                            Code("fixeddelay"),
                            Code("fixed-delay"),
                            Link(
                                "{{.Site.BaseURL}}{{.Site.LanguagePrefix}}/docs/ops/state/task_failure_recovery#fixed-delay-restart-strategy",
                                "here")),
                        Text(
                            "%s, %s: Failure rate restart strategy. More details can be found %s.",
                            Code("failurerate"),
                            Code("failure-rate"),
                            Link(
                                "{{.Site.BaseURL}}{{.Site.LanguagePrefix}}/docs/ops/state/task_failure_recovery#failure-rate-restart-strategy",
                                "here")),
                        Text(
                            "%s, %s: Exponential delay restart strategy. More details can be found %s.",
                            Code("exponential-delay"),
                            Code("exponentialdelay"),
                            Link(
                                "{{.Site.BaseURL}}{{.Site.LanguagePrefix}}/docs/ops/state/task_failure_recovery#exponential-delay-restart-strategy",
                                "here")))
                    .Text(
                        "If checkpointing is disabled, the default value is %s. "
                            + "If checkpointing is enabled, the default value is %s, and the default values of %s related config options will be used.",
                        Code("disable"),
                        Code("exponential-delay"),
                        Code("exponential-delay"))
                    .Build());
}
