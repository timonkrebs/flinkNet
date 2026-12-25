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

using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Core.Memory;
using FlinkNet.Types;

namespace FlinkNet.Api.TypeUtils.Runtime;

/// <summary>A key field of a <see cref="RowComparator"/>.</summary>
/// <param name="position">The position of the field.</param>
/// <param name="comparator">The comparator of the field, which accepts null.</param>
internal sealed class RowKey(int position, TypeComparator<object?> comparator) : KeyField<Row>
{
    public override TypeComparator Comparator => comparator;

    public override KeyField<Row> Duplicate() => new RowKey(position, comparator.Duplicate());

    public override int Hash(Row record) => comparator.Hash(GetKey(record));

    public override void SetReference(Row toCompare) => comparator.SetReference(GetKey(toCompare));

    public override bool EqualToReference(Row candidate) => comparator.EqualToReference(GetKey(candidate));

    public override int CompareToReference(KeyField<Row> referencedKey) =>
        comparator.CompareToReference((TypeComparator<object?>)referencedKey.Comparator);

    public override int Compare(Row first, Row second) => comparator.Compare(GetKey(first), GetKey(second));

    public override void PutNormalizedKey(Row record, MemorySegment target, int offset, int numBytes) =>
        comparator.PutNormalizedKey(GetKey(record), target, offset, numBytes);

    public override int ExtractKeys(object record, object?[] target, int index) =>
        comparator.ExtractKeys(GetKey((Row)record)!, target, index);

    private object? GetKey(Row record)
    {
        ArgumentNullException.ThrowIfNull(record);
        try
        {
            return record.GetField(position);
        }
        catch (IndexOutOfRangeException e)
        {
            throw new KeyFieldOutOfBoundsException(position, e);
        }
    }
}
