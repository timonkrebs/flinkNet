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
using FlinkNet.Configuration.Description;
using DescriptionDoc = FlinkNet.Configuration.Description.Description;

namespace FlinkNet.Configuration;

/// <summary>
/// Configuration options for the JobManager.
///
/// <para>PORT NOTE: only the option that <see cref="ExecutionConfig"/> reads is ported so far; the
/// others follow with the code that reads them.</para>
/// </summary>
[PublicEvolving]
public static class JobManagerOptions
{
    /// <summary>Config parameter determining the scheduler implementation.</summary>
    [Documentation.Section(
        Documentation.Sections.ExpertScheduling, Documentation.Sections.AllJobManager)]
    public static readonly ConfigOption<SchedulerType> Scheduler =
        ConfigOptions.Key("jobmanager.scheduler")
            .EnumType<SchedulerType>()
            .DefaultValue(SchedulerType.Default)
            .WithDescription(
                DescriptionDoc.Builder()
                    .Text(
                        "Determines which scheduler implementation is used to schedule tasks. "
                            + "If this option is not explicitly set, batch jobs will use the "
                            + "'AdaptiveBatch' scheduler as the default, while streaming jobs "
                            + "will default to the 'Default' scheduler. ")
                    .Build());

    /// <summary>Type of scheduler implementation.</summary>
    public enum SchedulerType
    {
        /// <summary>Default scheduler.</summary>
        [EnumDescription("Default scheduler")]
        Default,

        /// <summary>Adaptive scheduler.</summary>
        [LinkedDescription("Adaptive scheduler.", "adaptive-scheduler")]
        Adaptive,

        /// <summary>Adaptive batch scheduler.</summary>
        [LinkedDescription("Adaptive batch scheduler.", "adaptive-batch-scheduler")]
        AdaptiveBatch,
    }

    private sealed class LinkedDescriptionAttribute(string text, string anchor)
        : EnumDescriptionAttribute(text)
    {
        public override IInlineElement Description =>
            TextElement.Text(
                "%s More details can be found %s.",
                base.Description,
                LinkElement.Link(
                    "{{.Site.BaseURL}}{{.Site.LanguagePrefix}}/docs/deployment/elastic_scaling#" + anchor,
                    "here"));
    }
}
