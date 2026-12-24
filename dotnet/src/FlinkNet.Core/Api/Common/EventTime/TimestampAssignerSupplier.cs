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

namespace FlinkNet.Api.Common.EventTime;

/// <summary>The members of Java's <c>TimestampAssignerSupplier</c> that do not depend on the type of the
/// elements.</summary>
[PublicEvolving]
public static class TimestampAssignerSupplier
{
    /// <summary>Creates a supplier that always returns the given assigner.</summary>
    public static ITimestampAssignerSupplier<T> Of<T>(ITimestampAssigner<T> assigner)
    {
        ArgumentNullException.ThrowIfNull(assigner);
        return new DelegateTimestampAssignerSupplier<T>(_ => assigner);
    }

    /// <summary>Creates a supplier for an assigner that calls the given function.</summary>
    /// <param name="assigner">The function, see
    /// <see cref="ITimestampAssigner{T}.ExtractTimestamp"/>.</param>
    public static ITimestampAssignerSupplier<T> Of<T>(Func<T, long, long> assigner) =>
        Of(new DelegateTimestampAssigner<T>(assigner));

    /// <summary>Additional information available to
    /// <see cref="ITimestampAssignerSupplier{T}.CreateTimestampAssigner"/>. This can be access to an
    /// <see cref="IMetricGroup"/>, for example.</summary>
    public interface IContext
    {
        /// <summary>
        /// Returns the metric group for the context in which the created <see cref="ITimestampAssigner{T}"/>
        /// is used.
        ///
        /// <para>Instances of this class can be used to register new metrics with Flink and to create a
        /// nested hierarchy based on the group names. See <see cref="IMetricGroup"/> for more information
        /// for the metrics system.</para>
        /// </summary>
        IMetricGroup GetMetricGroup();
    }
}
