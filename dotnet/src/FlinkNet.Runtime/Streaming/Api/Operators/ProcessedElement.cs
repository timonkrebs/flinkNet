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

using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Util;

namespace FlinkNet.Streaming.Api.Operators;

/// <summary>
/// The element that a function is processing, as the function sees it in its context.
///
/// <para>PORT NOTE: Java repeats this code in the contexts of all operators.</para>
/// </summary>
/// <param name="output">The output of the operator.</param>
internal sealed class ProcessedElement(IOutput output)
{
    /// <summary>The element, or null if the function isn't processing one.</summary>
    public StreamRecord? Current { get; set; }

    /// <summary>
    /// The timestamp of the element, or null if it doesn't have one.
    ///
    /// <para>PORT NOTE: Java's operators for broadcast state return <c>Long.MIN_VALUE</c> for elements of the
    /// broadcast side without a timestamp, although their documentation says null.</para>
    /// </summary>
    public long? Timestamp
    {
        get
        {
            StreamRecord element = GetCurrent();
            return element.HasTimestamp ? element.Timestamp : null;
        }
    }

    /// <summary>
    /// Emits a record with the timestamp of the element to a side output.
    ///
    /// <para>PORT NOTE: if the element has no timestamp, the record has none either. In Java, it gets the
    /// timestamp <c>Long.MIN_VALUE</c>, with which some sinks can't cope.</para>
    /// </summary>
    public void Output<TSide>(OutputTag<TSide> outputTag, TSide value)
    {
        ArgumentNullException.ThrowIfNull(outputTag);
        output.Collect(outputTag, GetCurrent().CopyTo(value, new StreamRecord<TSide>(value)));
    }

    private StreamRecord GetCurrent() =>
        Current ?? throw new InvalidOperationException(
            "The context is only valid while the function processes an element.");
}
