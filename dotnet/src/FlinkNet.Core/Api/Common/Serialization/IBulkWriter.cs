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

namespace FlinkNet.Api.Common.Serialization;

/// <summary>
/// An encoder that encodes data in a bulk fashion, encoding many records together at a time.
///
/// <para>Examples for bulk encoding are most compressed formats, including formats like Parquet and ORC which
/// encode batches of records into blocks of column vectors.</para>
///
/// <para>The bulk encoder may be stateful and is bound to a single stream during its lifetime.</para>
/// </summary>
/// <typeparam name="T">The type of the elements encoded through this encoder.</typeparam>
[PublicEvolving]
public interface IBulkWriter<in T>
{
    /// <summary>
    /// Adds an element to the encoder. The encoder may temporarily buffer the element, or immediately write
    /// it to the stream.
    ///
    /// <para>It may be that adding this element fills up an internal buffer and causes the encoding and
    /// flushing of a batch of internally buffered elements.</para>
    /// </summary>
    /// <param name="element">The element to add.</param>
    /// <exception cref="IOException">Thrown, if the element cannot be added to the encoder, or if the output
    /// stream throws an exception.</exception>
    void AddElement(T element);

    /// <summary>
    /// Flushes all intermediate buffered data to the output stream. It is expected that flushing often may
    /// reduce the efficiency of the encoding.
    /// </summary>
    /// <exception cref="IOException">Thrown if the encoder cannot be flushed, or if the output stream throws
    /// an exception.</exception>
    void Flush();

    /// <summary>
    /// Finishes the writing. This must flush all internal buffers, finish encoding, and write footers.
    ///
    /// <para>The writer is not expected to handle any more records via <see cref="AddElement"/> after this
    /// method is called.</para>
    ///
    /// <para><b>Important:</b> This method MUST NOT close the stream that the writer writes to. Closing the
    /// stream is expected to happen through the invoker of this method afterwards.</para>
    /// </summary>
    /// <exception cref="IOException">Thrown if the finalization fails.</exception>
    void Finish();
}
