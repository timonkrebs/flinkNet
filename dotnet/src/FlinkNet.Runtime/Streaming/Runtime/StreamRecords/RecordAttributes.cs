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

namespace FlinkNet.Streaming.Runtime.StreamRecords;

/// <summary>
/// A RecordAttributes describes the attributes of records from the current RecordAttributes until the next
/// one is received. It provides stream task with information that can be used to optimize the stream task's
/// performance.
/// </summary>
/// <param name="isBacklog">See <see cref="IsBacklog"/>.</param>
[Experimental]
public class RecordAttributes(bool isBacklog) : StreamElement
{
    public static readonly RecordAttributes EmptyRecordAttributes = new RecordAttributesBuilder([]).Build();

    /// <summary>
    /// If it is true, then the records received after this element are stale and an operator can optionally
    /// buffer records until it is false. This allows an operator to optimize throughput at the cost of
    /// processing latency.
    /// </summary>
    public bool IsBacklog { get; } = isBacklog;

    public override bool Equals(object? obj) =>
        obj is RecordAttributes that && GetType() == that.GetType() && IsBacklog == that.IsBacklog;

    public override int GetHashCode() => IsBacklog.GetHashCode();

    public override string ToString() => $"RecordAttributes{{backlog={(IsBacklog ? "true" : "false")}}}";
}
