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
using FlinkNet.Core.Memory;
using FlinkNet.Types;

namespace FlinkNet.Api.Common.TypeUtils.Base;

/// <summary>Specialized comparator for <see cref="NullValue"/>: all NullValues are equal, so it
/// is stateless and shared as a singleton.</summary>
[Internal]
public class NullValueComparator : TypeComparator<NullValue>
{
    private static readonly NullValueComparator Singleton = new();

    private readonly TypeComparator[] _comparators;

    private NullValueComparator()
    {
        _comparators = [this];
    }

    /// <summary>Returns the NullValueComparator singleton instance.</summary>
    public static NullValueComparator GetInstance() => Singleton;

    public override int Hash(NullValue record) => record.GetHashCode();

    public override void SetReference(NullValue toCompare)
    {
    }

    public override bool EqualToReference(NullValue candidate) => true;

    public override int CompareToReference(TypeComparator<NullValue> referencedComparator) => 0;

    public override int Compare(NullValue first, NullValue second) => 0;

    public override int CompareSerialized(IDataInputView firstSource, IDataInputView secondSource) => 0;

    public override bool SupportsNormalizedKey => true;

    public override int NormalizeKeyLen => NullValue.GetInstance().MaxNormalizedKeyLen;

    public override bool IsNormalizedKeyPrefixOnly(int keyBytes) => keyBytes < NormalizeKeyLen;

    public override void PutNormalizedKey(NullValue record, MemorySegment target, int offset, int numBytes) =>
        record.CopyNormalizedKey(target, offset, numBytes);

    public override bool InvertNormalizedKey => false;

    public override TypeComparator<NullValue> Duplicate() => GetInstance();

    public override int ExtractKeys(object record, object?[] target, int index)
    {
        target[index] = record;
        return 1;
    }

    public override TypeComparator[] GetFlatComparators() => _comparators;

    // --------------------------------------------------------------------------------------------
    // unsupported normalization
    // --------------------------------------------------------------------------------------------

    public override bool SupportsSerializationWithKeyNormalization => false;

    public override void WriteWithKeyNormalization(NullValue record, IDataOutputView target) =>
        throw new NotSupportedException();

    public override NullValue ReadWithKeyDenormalization(NullValue reuse, IDataInputView source) =>
        throw new NotSupportedException();
}
