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

/// <summary>A collection of all configuration options that relate to state backend.</summary>
[PublicEvolving]
public static class StateBackendOptions
{
    // PORT NOTE: the descriptions have the spaces that are wrong in Java's.

    // ------------------------------------------------------------------------
    //  general state backend options
    // ------------------------------------------------------------------------

    /// <summary>
    /// The checkpoint storage used to store operator state locally within the cluster during execution.
    ///
    /// <para>The implementation can be specified either via their shortcut name, or via the class name of a
    /// <c>StateBackendFactory</c>. If a StateBackendFactory class name is specified, the factory is
    /// instantiated (via its zero-argument constructor) and its <c>CreateFromConfig</c> method is
    /// called.</para>
    ///
    /// <para>Recognized shortcut names are 'hashmap' and 'rocksdb'.</para>
    /// </summary>
    [Documentation.Section(Documentation.Sections.CommonStateBackends, Position = 1)]
    public static readonly ConfigOption<string> StateBackend =
        ConfigOptions.Key("state.backend.type")
            .StringType()
            .DefaultValue("hashmap")
            .WithDeprecatedKeys("state.backend")
            .WithDescription(
                DescriptionDoc.Builder()
                    .Text("The state backend to be used to store state.")
                    .LineBreak()
                    .Text(
                        "The implementation can be specified either via their shortcut name, or via the "
                            + "class name of a %s. If a factory is specified it is instantiated via its zero "
                            + "argument constructor and its %s method is called.",
                        Code("StateBackendFactory"),
                        Code("StateBackendFactory#createFromConfig(ReadableConfig, ClassLoader)"))
                    .LineBreak()
                    .Text("Recognized shortcut names are 'hashmap', 'rocksdb' and 'forst'.")
                    .Build());
}
