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
using FlinkNet.Core.Execution;
using static FlinkNet.Configuration.Description.TextElement;
using DescriptionDoc = FlinkNet.Configuration.Description.Description;

namespace FlinkNet.Configuration;

/// <summary>
/// The <see cref="ConfigOption{T}">configuration options</see> relevant for all Executors.
///
/// <para>PORT NOTE: the option <c>execution.submit-failed-job-on-application-error</c> is deprecated in Java,
/// and not ported.</para>
/// </summary>
[PublicEvolving]
public static class DeploymentOptions
{
    public static readonly ConfigOption<string> Target =
        ConfigOptions.Key("execution.target")
            .StringType()
            .NoDefaultValue()
            .WithDescription(
                DescriptionDoc.Builder()
                    .Text(
                        "The deployment target for the execution. This can take one of the following values "
                            + "when calling %s:",
                        Code("bin/flink run"))
                    .List(
                        Text("remote"),
                        Text("local"),
                        Text("yarn-application"),
                        Text("yarn-session"),
                        Text("kubernetes-application"),
                        Text("kubernetes-session"))
                    .Build());

    public static readonly ConfigOption<bool> Attached =
        ConfigOptions.Key("execution.attached")
            .BooleanType()
            .DefaultValue(false)
            .WithDescription("Specifies if the pipeline is submitted in attached or detached mode.");

    public static readonly ConfigOption<bool> ShutdownIfAttached =
        ConfigOptions.Key("execution.shutdown-on-attached-exit")
            .BooleanType()
            .DefaultValue(false)
            .WithDescription(
                "If the job is submitted in attached mode, perform a best-effort cluster shutdown when the "
                    + "CLI is terminated abruptly, e.g., in response to a user interrupt, such as typing "
                    + "Ctrl + C.");

    /// <summary>
    /// The class names of the <see cref="IJobListener"/>s, with their assemblies, such as
    /// <c>Example.Listener, Example</c>.
    /// </summary>
    public static readonly ConfigOption<IList<string>> JobListeners =
        ConfigOptions.Key("execution.job-listeners")
            .StringType()
            .AsList()
            .NoDefaultValue()
            .WithDescription(
                "Custom JobListeners to be registered with the execution environment. The registered "
                    + "listeners cannot have constructors with arguments.");

    /// <summary>
    /// The class names of the <see cref="IJobStatusChangedListenerFactory">factories</see> of listeners, with
    /// their assemblies, such as <c>Example.ListenerFactory, Example</c>.
    /// </summary>
    public static readonly ConfigOption<IList<string>> JobStatusChangedListeners =
        ConfigOptions.Key("execution.job-status-changed-listeners")
            .StringType()
            .AsList()
            .NoDefaultValue()
            .WithDescription(
                "When job is created or its status is changed, Flink will generate job event and notify job "
                    + "status changed listener.");

    public static readonly ConfigOption<bool> ShutdownOnApplicationFinish =
        ConfigOptions.Key("execution.shutdown-on-application-finish")
            .BooleanType()
            .DefaultValue(true)
            .WithDescription(
                "Whether a Flink Application cluster should shut down automatically after its application "
                    + "finishes (either successfully or as result of a failure). Has no effect for other "
                    + "deployment modes.");

    [Experimental]
    public static readonly ConfigOption<IList<string>> ProgramConfigWildcards =
        ConfigOptions.Key("execution.program-config.wildcards")
            .StringType()
            .AsList()
            .DefaultValues()
            .WithDescription(
                DescriptionDoc.Builder()
                    .Text(
                        "List of configuration keys that are allowed to be set in a user program regardless "
                            + "whether program configuration is enabled or not.")
                    .LineBreak()
                    .LineBreak()
                    .Text(
                        "Currently changes that are not backed by the Configuration class are always "
                            + "allowed.")
                    .Build());

    [Experimental]
    public static readonly ConfigOption<bool> ProgramConfigEnabled =
        ConfigOptions.Key("execution.program-config.enabled")
            .BooleanType()
            .DefaultValue(true)
            .WithDeprecatedKeys("execution.allow-client-job-configurations")
            .WithDescription(
                DescriptionDoc.Builder()
                    .Text(
                        "Determines whether configurations in the user program are allowed. By default, "
                            + "configuration can be set both on a cluster-level (via options) or within the "
                            + "user program (i.e. programmatic via environment setters). If disabled, all "
                            + "configuration must be defined on a cluster-level and programmatic setters in "
                            + "the user program are prohibited.")
                    .LineBreak()
                    .LineBreak()
                    .Text(
                        "Depending on your deployment mode failing the job might have different "
                            + "implications. Either your client that is trying to submit the job to an "
                            + "external cluster (session cluster deployment) throws the exception or the job "
                            + "manager (application mode deployment).")
                    .LineBreak()
                    .LineBreak()
                    .Text(
                        "The '%s' option lists configuration keys that are allowed to be set in user "
                            + "programs regardless of this setting.",
                        Text(ProgramConfigWildcards.Key))
                    .Build());

    [Experimental]
    public static readonly ConfigOption<bool> TerminateApplicationOnAnyJobException =
        ConfigOptions.Key("execution.terminate-application-on-any-job-terminated-exceptionally")
            .BooleanType()
            .DefaultValue(true)
            .WithDescription(
                "When it is set to true, the application will complete exceptionally if any job fails or is "
                    + "canceled. When it is set to false, the application will finish after all jobs reach "
                    + "terminal states.");
}
