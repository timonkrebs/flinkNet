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

namespace FlinkNet.Streaming.Api.Operators;

/// <summary>OperatorAttributes element provides Job Manager with information that can be used to optimize job
/// performance.</summary>
[Experimental]
public class OperatorAttributes
{
    internal OperatorAttributes(bool outputOnlyAfterEndOfStream, bool internalSorterSupported)
    {
        IsOutputOnlyAfterEndOfStream = outputOnlyAfterEndOfStream;
        IsInternalSorterSupported = internalSorterSupported;
    }

    /// <summary>
    /// True if and only if the operator only emits records after all its inputs have ended.
    ///
    /// <para>Here are the implications when it is true:</para>
    /// <list type="bullet">
    /// <item><description>The results of this operator as well as its chained operators have blocking
    /// partition type.</description></item>
    /// <item><description>This operator as well as its chained operators will be executed in batch
    /// mode.</description></item>
    /// </list>
    /// </summary>
    public bool IsOutputOnlyAfterEndOfStream { get; }

    /// <summary>True iff the operator uses an internal sorter to sort inputs by key. When it is true, the
    /// input records will not to be sorted externally before being fed into this operator.</summary>
    public bool IsInternalSorterSupported { get; }
}
