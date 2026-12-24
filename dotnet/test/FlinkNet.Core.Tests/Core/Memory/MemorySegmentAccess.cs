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

using FlinkNet.Core.Memory;

namespace FlinkNet.Tests.Core.Memory;

/// <summary>The methods that access a <see cref="MemorySegment"/>, for tests that check all of
/// them.</summary>
internal static class MemorySegmentAccess
{
    /// <summary>The methods that read or write one value at an index, with the size of this value.</summary>
    public static readonly (int Size, Action<MemorySegment, int> Access)[] SingleValues =
    [
        (1, (segment, index) => segment.Get(index)),
        (1, (segment, index) => segment.Put(index, 0)),
        (1, (segment, index) => segment.GetBoolean(index)),
        (1, (segment, index) => segment.PutBoolean(index, true)),

        (2, (segment, index) => segment.GetChar(index)),
        (2, (segment, index) => segment.GetCharBigEndian(index)),
        (2, (segment, index) => segment.GetCharLittleEndian(index)),
        (2, (segment, index) => segment.PutChar(index, 'a')),
        (2, (segment, index) => segment.PutCharBigEndian(index, 'a')),
        (2, (segment, index) => segment.PutCharLittleEndian(index, 'a')),

        (2, (segment, index) => segment.GetShort(index)),
        (2, (segment, index) => segment.GetShortBigEndian(index)),
        (2, (segment, index) => segment.GetShortLittleEndian(index)),
        (2, (segment, index) => segment.PutShort(index, 42)),
        (2, (segment, index) => segment.PutShortBigEndian(index, 42)),
        (2, (segment, index) => segment.PutShortLittleEndian(index, 42)),

        (4, (segment, index) => segment.GetInt(index)),
        (4, (segment, index) => segment.GetIntBigEndian(index)),
        (4, (segment, index) => segment.GetIntLittleEndian(index)),
        (4, (segment, index) => segment.PutInt(index, 42)),
        (4, (segment, index) => segment.PutIntBigEndian(index, 42)),
        (4, (segment, index) => segment.PutIntLittleEndian(index, 42)),

        (8, (segment, index) => segment.GetLong(index)),
        (8, (segment, index) => segment.GetLongBigEndian(index)),
        (8, (segment, index) => segment.GetLongLittleEndian(index)),
        (8, (segment, index) => segment.PutLong(index, 42)),
        (8, (segment, index) => segment.PutLongBigEndian(index, 42)),
        (8, (segment, index) => segment.PutLongLittleEndian(index, 42)),

        (4, (segment, index) => segment.GetFloat(index)),
        (4, (segment, index) => segment.GetFloatBigEndian(index)),
        (4, (segment, index) => segment.GetFloatLittleEndian(index)),
        (4, (segment, index) => segment.PutFloat(index, 42)),
        (4, (segment, index) => segment.PutFloatBigEndian(index, 42)),
        (4, (segment, index) => segment.PutFloatLittleEndian(index, 42)),

        (8, (segment, index) => segment.GetDouble(index)),
        (8, (segment, index) => segment.GetDoubleBigEndian(index)),
        (8, (segment, index) => segment.GetDoubleLittleEndian(index)),
        (8, (segment, index) => segment.PutDouble(index, 42)),
        (8, (segment, index) => segment.PutDoubleBigEndian(index, 42)),
        (8, (segment, index) => segment.PutDoubleLittleEndian(index, 42)),
    ];
}
