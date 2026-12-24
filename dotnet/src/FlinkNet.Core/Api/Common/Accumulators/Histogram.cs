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

namespace FlinkNet.Api.Common.Accumulators;

/// <summary>
/// Histogram accumulator, which builds a histogram in a distributed manner. Implemented as a sorted
/// dictionary, so that the entries are sorted according to the values.
///
/// <para>This class does not extend to continuous values later, because it makes no attempt to put the
/// data in bins.</para>
/// </summary>
[Public]
public class Histogram : IAccumulator<int, SortedDictionary<int, int>>
{
    /// <summary>How often each value has been added.</summary>
    public SortedDictionary<int, int> LocalValue { get; private set; } = new();

    public void Add(int value) => Add(value, 1);

    public void Merge(IAccumulator<int, SortedDictionary<int, int>> other)
    {
        // a copy, because a histogram can be merged with itself
        foreach ((int value, int count) in other.LocalValue.ToArray())
        {
            Add(value, count);
        }
    }

    private void Add(int value, int count) =>
        LocalValue[value] = LocalValue.GetValueOrDefault(value) + count;

    public void ResetLocal() => LocalValue.Clear();

    public Histogram Clone() => new() { LocalValue = new SortedDictionary<int, int>(LocalValue) };

    IAccumulator<int, SortedDictionary<int, int>> IAccumulator<int, SortedDictionary<int, int>>.Clone() =>
        Clone();

    public override string ToString() => JavaPrimitives.DeepToString(LocalValue);
}
