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
using FlinkNet.Api.Common.Watermarks;
using FlinkNet.Metrics.Groups;

namespace FlinkNet.Api.Connector.Source;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>
/// The interface that exposes some context from runtime to the <see cref="ISourceReader{T, TSplit}"/>.
///
/// <para>PORT NOTE: the class loader of the user code is left out. .NET loads the code of a job differently
/// (see <see cref="Common.Functions.IRuntimeContext"/>).</para>
/// </summary>
[Public]
public interface ISourceReaderContext
{
    /// <summary>Returns the metric group this source belongs to.</summary>
    ISourceReaderMetricGroup GetMetricGroup();

    /// <summary>Gets the configuration with which Flink was started.</summary>
    Configuration GetConfiguration();

    /// <summary>Gets the hostname of the machine where this reader is executed. This can be used to request
    /// splits local to the machine, if needed.</summary>
    string LocalHostName { get; }

    /// <summary>The index of this subtask.</summary>
    int IndexOfSubtask { get; }

    /// <summary>Sends a split request to the source's split enumerator. This will result in a call to the
    /// <see cref="ISplitEnumerator{TSplit, TCheckpoint}.HandleSplitRequest"/> method, with this reader's
    /// parallel subtask ID and the hostname where this reader runs.</summary>
    void SendSplitRequest();

    /// <summary>
    /// Send a source event to the source coordinator.
    /// </summary>
    /// <param name="sourceEvent">The source event to send to the coordinator.</param>
    void SendSourceEventToCoordinator(ISourceEvent sourceEvent);

    /// <summary>The current parallelism of this source.</summary>
    int CurrentParallelism => throw new NotSupportedException();

    /// <summary>
    /// Send the watermark to source output.
    ///
    /// <para>This should only be used for DataStream v2.</para>
    /// </summary>
    void EmitWatermark(IWatermark watermark) => throw new NotSupportedException();
}
