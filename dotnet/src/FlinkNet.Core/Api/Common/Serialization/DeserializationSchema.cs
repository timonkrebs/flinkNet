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
using FlinkNet.Metrics;

namespace FlinkNet.Api.Common.Serialization;

/// <summary>The members of Java's <c>DeserializationSchema</c> that do not depend on the type of the
/// elements.</summary>
[Public]
public static class DeserializationSchema
{
    /// <summary>
    /// A contextual information provided for <see cref="IDeserializationSchema{T}.Open"/>. It can be used to
    /// register user metrics via <see cref="GetMetricGroup"/>.
    ///
    /// <para>PORT NOTE: Java also gives access to the class loader of the user code. .NET loads the code of a
    /// job differently (see <see cref="Functions.IRuntimeContext"/>).</para>
    /// </summary>
    [PublicEvolving]
    public interface IInitializationContext
    {
        /// <summary>
        /// Returns the metric group for the parallel subtask of the source that runs this
        /// <see cref="IDeserializationSchema{T}"/>.
        ///
        /// <para>Instances of this class can be used to register new metrics with Flink and to create a
        /// nested hierarchy based on the group names. See <see cref="IMetricGroup"/> for more information
        /// for the metrics system.</para>
        /// </summary>
        IMetricGroup GetMetricGroup();
    }
}
