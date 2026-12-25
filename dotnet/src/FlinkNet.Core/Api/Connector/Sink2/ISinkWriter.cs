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
using FlinkNet.Api.Common.EventTime;

namespace FlinkNet.Api.Connector.Sink2;

/// <summary>
/// The <see cref="ISinkWriter{TInput}"/> is responsible for writing data.
/// </summary>
/// <typeparam name="TInput">The type of the sink writer's input.</typeparam>
[Public]
public interface ISinkWriter<in TInput> : IDisposable
{
    /// <summary>
    /// Adds an element to the writer.
    /// </summary>
    /// <param name="element">The input record.</param>
    /// <param name="context">The additional information about the input record.</param>
    /// <exception cref="IOException">Thrown if fail to add an element.</exception>
    void Write(TInput element, SinkWriter.IContext context);

    /// <summary>Called on checkpoint or end of input so that the writer flushes all pending data for
    /// at-least-once.</summary>
    void Flush(bool endOfInput);

    /// <summary>
    /// Adds a watermark to the writer.
    ///
    /// <para>This method is intended for advanced sinks that propagate watermarks.</para>
    /// </summary>
    /// <param name="watermark">The watermark.</param>
    /// <exception cref="IOException">Thrown if fail to add a watermark.</exception>
    void WriteWatermark(Watermark watermark)
    {
    }
}
