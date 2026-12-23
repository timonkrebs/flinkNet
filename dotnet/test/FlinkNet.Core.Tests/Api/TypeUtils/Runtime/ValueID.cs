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
using FlinkNet.Types;

namespace FlinkNet.Tests.Api.TypeUtils.Runtime;

/// <summary>
/// A custom value with an id of 128 bits (port of the Java test class).
///
/// <para>PORT NOTE: two longs replace Java's <c>UUID</c>, because a <see cref="Guid"/> has a
/// different order and hash.</para>
/// </summary>
public sealed class ValueID : IValue, IComparable<ValueID>
{
    private long _mostSignificantBits;

    private long _leastSignificantBits;

    public ValueID()
        : this(Random.Shared.NextInt64(), Random.Shared.NextInt64())
    {
    }

    public ValueID(long mostSignificantBits, long leastSignificantBits)
    {
        _mostSignificantBits = mostSignificantBits;
        _leastSignificantBits = leastSignificantBits;
    }

    public int CompareTo(ValueID? other)
    {
        int comp = _mostSignificantBits.CompareTo(other!._mostSignificantBits);
        return comp != 0 ? comp : _leastSignificantBits.CompareTo(other._leastSignificantBits);
    }

    public void Write(IDataOutputView output)
    {
        output.WriteLong(_mostSignificantBits);
        output.WriteLong(_leastSignificantBits);
    }

    public void Read(IDataInputView input)
    {
        _mostSignificantBits = input.ReadLong();
        _leastSignificantBits = input.ReadLong();
    }

    public override bool Equals(object? obj) => obj is ValueID other && CompareTo(other) == 0;

    public override int GetHashCode() => HashCode.Combine(_mostSignificantBits, _leastSignificantBits);
}
