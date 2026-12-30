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

namespace FlinkNet.Runtime.ExecutionGraphs;

/// <summary>This class represents the range of index. The range is inclusive.</summary>
public class IndexRange
{
    public IndexRange(int startIndex, int endIndex)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(startIndex);
        ArgumentOutOfRangeException.ThrowIfLessThan(endIndex, startIndex);
        StartIndex = startIndex;
        EndIndex = endIndex;
    }

    public int StartIndex { get; }

    public int EndIndex { get; }

    public int Size => EndIndex - StartIndex + 1;

    public override string ToString() => FormattableString.Invariant($"[{StartIndex}, {EndIndex}]");

    public override int GetHashCode() => (StartIndex * 31) + EndIndex;

    public override bool Equals(object? obj) =>
        obj is IndexRange that
            && that.GetType() == GetType()
            && that.StartIndex == StartIndex
            && that.EndIndex == EndIndex;
}
