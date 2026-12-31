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

using System.Globalization;
using FlinkNet.Annotations;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Util;

namespace FlinkNet.Streaming.Api.Watermarks;

/// <summary>
/// A Watermark tells operators that no elements with a timestamp older or equal to the watermark timestamp
/// should arrive at the operator. Watermarks are emitted at the sources and propagate through the operators
/// of the topology. Operators must themselves emit watermarks to downstream operators using
/// <see cref="Operators.IOutput.EmitWatermark(Watermark)"/>. Operators that do not internally buffer elements
/// can always forward the watermark that they receive. Operators that buffer elements, such as window
/// operators, must forward a watermark after emission of elements that is triggered by the arriving
/// watermark.
///
/// <para>In some cases a watermark is only a heuristic and operators should be able to deal with late
/// elements. They can either discard those or update the result and emit updates/retractions to downstream
/// operations.</para>
///
/// <para>When a source closes it will emit a final watermark with timestamp <c>long.MaxValue</c>. When an
/// operator receives this it will know that no more input will be arriving in the future.</para>
/// </summary>
/// <param name="timestamp">The timestamp of the watermark in milliseconds.</param>
[PublicEvolving]
public class Watermark(long timestamp) : StreamElement
{
    /// <summary>The watermark that signifies end-of-event-time.</summary>
    public static readonly Watermark MaxWatermark = new(long.MaxValue);

    /// <summary>The watermark that signifies is used before any actual watermark has been
    /// generated.</summary>
    public static readonly Watermark Uninitialized = new(long.MinValue);

    // ------------------------------------------------------------------------

    /// <summary>The timestamp associated with this <see cref="Watermark"/> in milliseconds.</summary>
    public long Timestamp { get; } = timestamp;

    // ------------------------------------------------------------------------

    public override bool Equals(object? obj) =>
        ReferenceEquals(this, obj)
            || (obj is Watermark that && GetType() == that.GetType() && Timestamp == that.Timestamp);

    public override int GetHashCode() => JavaPrimitives.HashCode(Timestamp);

    public override string ToString() =>
        string.Create(CultureInfo.InvariantCulture, $"Watermark @ {Timestamp}");
}
