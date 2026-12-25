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
using FlinkNet.Util;

namespace FlinkNet.Api.Connector.Source;

/// <summary>
/// A class containing the splits assignment to the source readers.
///
/// <para>The assignment is always incremental. In other words, splits in the assignment are simply added to
/// the existing assignment.</para>
/// </summary>
/// <typeparam name="TSplit">The type of the splits.</typeparam>
[Public]
public sealed class SplitsAssignment<TSplit>
    where TSplit : ISourceSplit
{
    public SplitsAssignment(IDictionary<int, IList<TSplit>> assignment)
    {
        Assignment = assignment;
    }

    public SplitsAssignment(TSplit split, int subtask)
        : this(new Dictionary<int, IList<TSplit>> { [subtask] = [split] })
    {
    }

    /// <summary>A mapping from subtask ID to their split assignment.</summary>
    public IDictionary<int, IList<TSplit>> Assignment { get; }

    public override string ToString() => JavaPrimitives.DeepToString(Assignment);
}
