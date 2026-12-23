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
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Tuples;
using FlinkNet.Core.Memory;

namespace FlinkNet.Api.TypeUtils.Runtime;

/// <summary>Serializer for <see cref="Tuple0"/>, which writes a fixed marker byte.</summary>
[Internal]
public sealed class Tuple0Serializer : TupleSerializer<Tuple0>
{
    /// <summary>Sharable instance of the Tuple0Serializer.</summary>
    public static readonly Tuple0Serializer Instance = new();

    private Tuple0Serializer()
        : base([])
    {
    }

    public override Tuple0Serializer Duplicate() => this;

    public override Tuple0 CreateInstance() => Tuple0.Instance;

    public override Tuple0 Copy(Tuple0 from) => from;

    public override Tuple0 Copy(Tuple0 from, Tuple0 reuse) => reuse;

    public override int Length => 1;

    public override void Serialize(Tuple0 record, IDataOutputView target)
    {
        ArgumentNullException.ThrowIfNull(record);
        target.WriteByte(42);
    }

    public override Tuple0 Deserialize(IDataInputView source)
    {
        source.ReadByte();
        return Tuple0.Instance;
    }

    public override Tuple0 Deserialize(Tuple0 reuse, IDataInputView source)
    {
        source.ReadByte();
        return reuse;
    }

    public override void Copy(IDataInputView source, IDataOutputView target) =>
        target.WriteByte(source.ReadByte());

    public override TypeSerializerSnapshot<Tuple0> SnapshotConfiguration() =>
        new Tuple0SerializerSnapshot();

    // ------------------------------------------------------------------------

    public override int GetHashCode() => typeof(Tuple0Serializer).GetHashCode();

    public override bool Equals(object? obj) => obj is Tuple0Serializer;

    public override string ToString() => "Tuple0Serializer";
}
