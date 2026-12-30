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
/// <see cref="ConfigOption{T}"/>s specific for a single execution of a user program.
///
/// <para>PORT NOTE: only the options that <see cref="ExecutionConfig"/> and
/// <see cref="CheckpointingOptions"/> read are ported so far; the others follow with the code that reads
/// them.</para>
/// </summary>
[PublicEvolving]
public static class ExecutionOptions
{
    /// <summary>A special marker value for disabling buffer timeout.</summary>
    public const long DisabledNetworkBufferTimeout = -1L;

    /// <summary>A special marker value for flushing network buffers after each record.</summary>
    public const long FlushAfterEveryRecord = 0L;

    public static readonly ConfigOption<RuntimeExecutionMode> RuntimeMode =
        ConfigOptions.Key("execution.runtime-mode")
            .EnumType<RuntimeExecutionMode>()
            .DefaultValue(RuntimeExecutionMode.Streaming)
            .WithDescription(
                "Runtime execution mode of DataStream programs. Among other things, "
                    + "this controls task scheduling, network shuffle behavior, and time semantics.");

    /// <summary>
    /// Should be moved to <see cref="CheckpointingOptions"/> along with
    /// <see cref="ExecutionConfig.IsUseSnapshotCompression"/>, which should be put into
    /// <c>CheckpointConfig</c>.
    /// </summary>
    public static readonly ConfigOption<bool> SnapshotCompression =
        ConfigOptions.Key("execution.checkpointing.snapshot-compression")
            .BooleanType()
            .DefaultValue(false)
            .WithDescription("Tells if we should use compression for the state snapshot data or not");

    /// <summary>
    /// The max limit of in-flight records number in async state execution, 'in-flight' refers to
    /// the records that have entered the operator but have not yet been processed and emitted to
    /// the downstream. If the in-flight records number exceeds the limit, the newly records
    /// entering will be blocked until the in-flight records number drops below the limit.
    /// </summary>
    [Experimental]
    [Documentation.ExcludeFromDocumentation("This is an experimental option, internal use only for now.")]
    public static readonly ConfigOption<int> AsyncStateTotalBufferSize =
        ConfigOptions.Key("execution.async-state.total-buffer-size")
            .IntType()
            .DefaultValue(6000)
            .WithDescription(
                "The max limit of in-flight records number in async state execution, 'in-flight' refers"
                    + " to the records that have entered the operator but have not yet been processed and"
                    + " emitted to the downstream. If the in-flight records number exceeds the limit,"
                    + " the newly records entering will be blocked until the in-flight records number drops below the limit.");

    /// <summary>
    /// The size of buffer under async state execution. Async state execution provides a buffer
    /// mechanism to reduce state access. When the number of state requests in the buffer exceeds
    /// the batch size, a batched state execution would be triggered. Larger batch sizes will bring
    /// higher end-to-end latency, this option works with
    /// <see cref="AsyncStateActiveBufferTimeout"/> to control the frequency of triggering.
    /// </summary>
    [Experimental]
    [Documentation.ExcludeFromDocumentation("This is an experimental option, internal use only for now.")]
    public static readonly ConfigOption<int> AsyncStateActiveBufferSize =
        ConfigOptions.Key("execution.async-state.active-buffer-size")
            .IntType()
            .DefaultValue(1000)
            .WithDescription(
                "The size of buffer under async state execution. Async state execution provides a buffer mechanism to reduce state access."
                    + " When the number of state requests in the active buffer exceeds the batch size,"
                    + " a batched state execution would be triggered. Larger batch sizes will bring higher end-to-end latency,"
                    + " this option works with 'execution.async-state.active-buffer-timeout' to control the frequency of triggering.");

    /// <summary>
    /// The timeout of buffer triggering in milliseconds. If the buffer has not reached the
    /// <see cref="AsyncStateActiveBufferSize"/> within 'buffer-timeout' milliseconds, a trigger
    /// will perform actively.
    /// </summary>
    [Experimental]
    [Documentation.ExcludeFromDocumentation("This is an experimental option, internal use only for now.")]
    public static readonly ConfigOption<long> AsyncStateActiveBufferTimeout =
        ConfigOptions.Key("execution.async-state.active-buffer-timeout")
            .LongType()
            .DefaultValue(1000L)
            .WithDescription(
                "The timeout of buffer triggering in milliseconds. If the buffer has not reached the"
                    + " 'execution.async-state.active-buffer-size' within 'buffer-timeout' milliseconds,"
                    + " a trigger will perform actively.");
}
