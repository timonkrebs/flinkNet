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
using FlinkNet.Runtime.State;

namespace FlinkNet.Runtime.Io.Network.Api.Writer;

/// <summary>
/// The <see cref="SubtaskStateMapper"/> narrows down the subtasks that need to be read during rescaling to
/// recover from a particular subtask when in-flight data has been stored in the checkpoint.
///
/// <para>Mappings of old subtasks to new subtasks may be unique or non-unique. A unique assignment means that
/// a particular old subtask is only assigned to exactly one new subtask. Non-unique assignments require
/// filtering downstream. That means that the receiver side has to cross-verify for a deserialized record if
/// it truly belongs to the new subtask or not. Most <see cref="SubtaskStateMapper"/> will only produce unique
/// assignments and are thus optimal. Some rescaler, such as <see cref="Range"/>, create a mixture of unique
/// and non-unique mappings, where downstream tasks need to filter on some mapped subtasks.</para>
/// </summary>
[Internal]
public enum SubtaskStateMapper
{
    /// <summary>Extra state is redistributed to other subtasks without any specific guarantee (only that up-
    /// and downstream are matched).</summary>
    Arbitrary,

    /// <summary>Restores extra subtasks to the first subtask.</summary>
    First,

    /// <summary>
    /// Replicates the state to all subtasks. This rescaling causes a huge overhead and completely relies on
    /// filtering the data downstream.
    ///
    /// <para>This strategy should only be used as a fallback.</para>
    /// </summary>
    Full,

    /// <summary>
    /// Remaps old ranges to new ranges. For minor rescaling that means that new subtasks are mostly assigned
    /// 2 old subtasks.
    ///
    /// <para>Example:</para>
    /// <code><![CDATA[
    /// old assignment: 0 -> [0;43); 1 -> [43;87); 2 -> [87;128)
    /// new assignment: 0 -> [0;64]; 1 -> [64;128)
    /// ]]></code>
    ///
    /// <para>subtask 0 recovers data from old subtask 0 + 1 and subtask 1 recovers data from old subtask 1 +
    /// 2</para>
    ///
    /// <para>For all downscale from n to [n-1 .. n/2], each new subtasks get exactly two old subtasks
    /// assigned.</para>
    ///
    /// <para>For all upscale from n to [n+1 .. 2*n-1], most subtasks get two old subtasks assigned, except
    /// the two outermost.</para>
    ///
    /// <para>Larger scale factors (<c>&lt;n/2</c>, <c>&gt;2*n</c>), will increase the number of old subtasks
    /// accordingly. However, they will also create more unique assignment, where an old subtask is
    /// exclusively assigned to a new subtask. Thus, the number of non-unique mappings is upper bound by
    /// 2*n.</para>
    /// </summary>
    Range,

    /// <summary>
    /// Redistributes subtask state in a round robin fashion. Returns a mapping of <c>newIndex -&gt;
    /// oldIndexes</c>.
    ///
    /// <para>For <c>oldParallelism &lt; newParallelism</c>, that mapping is trivial. For example if
    /// oldParallelism = 6 and newParallelism = 10.</para>
    /// <code>
    /// New index | Old indexes
    /// 0         | 0
    /// 1         | 1
    /// ...
    /// 5         | 5
    /// 6         |
    /// ...
    /// 9         |
    /// </code>
    ///
    /// <para>For <c>oldParallelism &gt; newParallelism</c>, new indexes get multiple assignments by wrapping
    /// around assignments in a round-robin fashion. For example if oldParallelism = 10 and newParallelism =
    /// 4.</para>
    /// <code>
    /// New index | Old indexes
    /// 0         | 0, 4, 8
    /// 1         | 1, 5, 9
    /// 2         | 2, 6
    /// 3         | 3, 7
    /// </code>
    /// </summary>
    RoundRobin,

    /// <summary>The state of the partitioner can't be redistributed.</summary>
    Unsupported,
}

/// <summary>The mappings of the <see cref="SubtaskStateMapper"/>s.</summary>
[Internal]
public static class SubtaskStateMappers
{
    /// <summary>Returns all old subtask indexes that need to be read to restore all buffers for the given new
    /// subtask index on rescale.</summary>
    /// <param name="mapper">How the state is redistributed.</param>
    /// <param name="newSubtaskIndex">The index of the new subtask.</param>
    /// <param name="oldNumberOfSubtasks">The number of subtasks that have taken the checkpoint.</param>
    /// <param name="newNumberOfSubtasks">The number of subtasks that restore it.</param>
    /// <exception cref="NotSupportedException">If the partitioner does not support rescaling.</exception>
    public static int[] GetOldSubtasks(
        this SubtaskStateMapper mapper, int newSubtaskIndex, int oldNumberOfSubtasks, int newNumberOfSubtasks)
    {
        switch (mapper)
        {
            // The current implementation uses round robin but that may be changed later.
            case SubtaskStateMapper.Arbitrary or SubtaskStateMapper.RoundRobin:
                var subtasks = new List<int>((oldNumberOfSubtasks / newNumberOfSubtasks) + 1);
                for (int subtask = newSubtaskIndex;
                    subtask < oldNumberOfSubtasks;
                    subtask += newNumberOfSubtasks)
                {
                    subtasks.Add(subtask);
                }

                return [.. subtasks];
            case SubtaskStateMapper.First:
                return newSubtaskIndex == 0 ? [.. Enumerable.Range(0, oldNumberOfSubtasks)] : [];
            case SubtaskStateMapper.Full:
                return [.. Enumerable.Range(0, oldNumberOfSubtasks)];
            case SubtaskStateMapper.Range:
                // the actual maxParallelism cancels out
                const int maxParallelism = KeyGroupRangeAssignment.UpperBoundMaxParallelism;
                KeyGroupRange newRange = KeyGroupRangeAssignment.ComputeKeyGroupRangeForOperatorIndex(
                    maxParallelism, newNumberOfSubtasks, newSubtaskIndex);
                int start = KeyGroupRangeAssignment.ComputeOperatorIndexForKeyGroup(
                    maxParallelism, oldNumberOfSubtasks, newRange.StartKeyGroup);
                int end = KeyGroupRangeAssignment.ComputeOperatorIndexForKeyGroup(
                    maxParallelism, oldNumberOfSubtasks, newRange.EndKeyGroup);
                return [.. Enumerable.Range(start, end + 1 - start)];
            case SubtaskStateMapper.Unsupported:
                throw new NotSupportedException(
                    "Cannot rescale the given pointwise partitioner.\n"
                        + "Did you change the partitioner to forward or rescale?\n"
                        + "It may also help to add an explicit shuffle().");
            default:
                throw new ArgumentOutOfRangeException(nameof(mapper), mapper, null);
        }
    }

    /// <summary>Returns true iff this mapper can potentially lead to ambiguous mappings where the different
    /// new subtasks map to the same old subtask. The assumption is that such replicated data needs to be
    /// filtered.</summary>
    public static bool IsAmbiguous(this SubtaskStateMapper mapper) =>
        mapper is SubtaskStateMapper.Full or SubtaskStateMapper.Range;
}
