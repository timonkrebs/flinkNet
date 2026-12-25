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

namespace FlinkNet.Api.Connector.Source;

/// <summary>
/// Sources that implement this interface will dynamically infer the source's parallelism when it is
/// unspecified. It will be invoked during the Flink runtime before the source vertex is scheduled.
///
/// <para>The implementations typically work together with the <see cref="ISource{T, TSplit, TEnumChk}"/> and
/// are currently only effective for batch jobs that use the adaptive batch scheduler.</para>
/// </summary>
[PublicEvolving]
public interface IDynamicParallelismInference
{
    /// <summary>A context that provides dynamic parallelism decision infos.</summary>
    [PublicEvolving]
    public interface IContext
    {
        /// <summary>The dynamic filtering info of the source vertex, or null.</summary>
        IDynamicFilteringInfo? DynamicFilteringInfo { get; }

        /// <summary>The upper bound for the inferred parallelism.</summary>
        int ParallelismInferenceUpperBound { get; }

        /// <summary>The average size of data volume (in bytes) to expect each task instance to
        /// process.</summary>
        long DataVolumePerTask { get; }
    }

    /// <summary>
    /// The method is invoked on the master (JobManager) before the initialization of the source vertex.
    /// </summary>
    /// <param name="context">The context to get dynamic parallelism decision infos.</param>
    int InferParallelism(IContext context);
}
