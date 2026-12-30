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
using static FlinkNet.Configuration.Description.TextElement;
using DescriptionDoc = FlinkNet.Configuration.Description.Description;

namespace FlinkNet.Configuration;

/// <summary>
/// The set of configuration options relating to network stack.
///
/// <para>PORT NOTE: the other options follow with the code that reads them.</para>
/// </summary>
[PublicEvolving]
public static class NettyShuffleEnvironmentOptions
{
    /// <summary>The timeout for requesting buffers for each channel.</summary>
    [Documentation.ExcludeFromDocumentation(
        "This option is purely implementation related, and may be removed as the implementation changes.")]
    public static readonly ConfigOption<TimeSpan> NetworkBuffersRequestTimeout =
        ConfigOptions.Key("taskmanager.network.memory.buffers-request-timeout")
            .DurationType()
            .DefaultValue(TimeSpan.FromMilliseconds(30000L))
            .WithDeprecatedKeys("taskmanager.network.memory.exclusive-buffers-request-timeout-ms")
            .WithDescription(
                "The timeout for requesting buffers for each channel. Since the number of maximum buffers "
                    + "and the number of required buffers is not the same for local buffer pools, there may "
                    + "be deadlock cases that the upstreamtasks have occupied all the buffers and the "
                    + "downstream tasks are waiting for the exclusive buffers. The timeout breaksthe tie by "
                    + "failing the request of exclusive buffers and ask users to increase the number of "
                    + "total buffers.");

    /// <summary>Whether to improve the rebalance and rescale partitioners to adaptive partition.</summary>
    [Documentation.Section(Documentation.Sections.AllTaskManagerNetwork)]
    public static readonly ConfigOption<bool> AdaptivePartitionerEnabled =
        ConfigOptions.Key("taskmanager.network.adaptive-partitioner.enabled")
            .BooleanType()
            .DefaultValue(false)
            .WithDescription(
                "Whether to enable adaptive partitioner feature for rescale and rebalance partitioners based "
                    + "on the load of the downstream tasks.");

    /// <summary>Maximum number of channels to traverse when looking for the most idle channel for rescale and
    /// rebalance partitioners when <see cref="AdaptivePartitionerEnabled"/> is true.</summary>
    [Documentation.Section(Documentation.Sections.AllTaskManagerNetwork)]
    public static readonly ConfigOption<int> AdaptivePartitionerMaxTraverseSize =
        ConfigOptions.Key("taskmanager.network.adaptive-partitioner.max-traverse-size")
            .IntType()
            .DefaultValue(4)
            .WithDescription(
                DescriptionDoc.Builder()
                    .Text(
                        "Maximum number of channels to traverse when looking for the most idle channel for "
                            + "rescale and rebalance partitioners when %s is enabled.",
                        Code(AdaptivePartitionerEnabled.Key))
                    .LineBreak()
                    .Text("Note, the value of the configuration option must be greater than `1`.")
                    .Build());
}
