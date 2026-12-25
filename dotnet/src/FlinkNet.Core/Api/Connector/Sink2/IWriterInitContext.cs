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
using FlinkNet.Api.Common.Operators;
using FlinkNet.Api.Common.Serialization;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Metrics.Groups;

namespace FlinkNet.Api.Connector.Sink2;

/// <summary>
/// The interface exposes some runtime info for creating an <see cref="ISinkWriter{TInput}"/>.
///
/// <para>PORT NOTE: the class loader of the user code is left out. .NET loads the code of a job differently
/// (see <see cref="Common.Functions.IRuntimeContext"/>).</para>
/// </summary>
[Public]
public interface IWriterInitContext : IInitContext
{
    /// <summary>
    /// Returns the mailbox executor that allows to execute actions inside the task thread in between record
    /// processing.
    ///
    /// <para>Note that this method should not be used per-record for performance reasons in the same way as
    /// records should not be sent to the external system individually. Rather, implementers are expected to
    /// batch records and only enqueue a single action per batch to handle the result.</para>
    /// </summary>
    IMailboxExecutor GetMailboxExecutor();

    /// <summary>Returns an <see cref="IProcessingTimeService"/> that can be used to get the current time and
    /// register timers.</summary>
    IProcessingTimeService GetProcessingTimeService();

    /// <summary>Returns the metric group this writer belongs to.</summary>
    ISinkWriterMetricGroup GetMetricGroup();

    /// <summary>Provides a view on this context as a
    /// <see cref="SerializationSchema.IInitializationContext"/>.</summary>
    SerializationSchema.IInitializationContext AsSerializationSchemaInitializationContext();

    /// <summary>Whether object reuse has been enabled or disabled.</summary>
    bool IsObjectReuseEnabled { get; }

    /// <summary>Creates a serializer for the type of sink's input.</summary>
    TypeSerializer<TIn> CreateInputSerializer<TIn>();

    /// <summary>
    /// Returns a metadata consumer, or null if there is none. The <see cref="ISinkWriter{TInput}"/> can
    /// publish metadata events of type <typeparamref name="TMeta"/> to the consumer.
    ///
    /// <para>It is recommended to use a separate thread pool to publish the metadata because enqueuing a lot
    /// of these messages in the mailbox may lead to a performance decrease.</para>
    /// </summary>
    Action<TMeta>? MetadataConsumer<TMeta>() => null;
}
