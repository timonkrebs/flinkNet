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

/// <summary>Type serializer for the mutable <see cref="DoubleValue"/>, with the same wire format as
/// the serializer of the primitive.</summary>
[Internal]
public sealed class DoubleValueSerializer : TypeSerializerSingleton<DoubleValue>
{
    /// <summary>Sharable instance of the DoubleValueSerializer.</summary>
    public static readonly DoubleValueSerializer Instance = new();

    public override bool IsImmutableType => false;

    public override DoubleValue CreateInstance() => new();

    public override DoubleValue Copy(DoubleValue from) => Copy(from, new DoubleValue());

    public override DoubleValue Copy(DoubleValue from, DoubleValue reuse)
    {
        reuse.SetValue(from.GetValue());
        return reuse;
    }

    public override int Length => 8;

    public override void Serialize(DoubleValue record, IDataOutputView target) => record.Write(target);

    public override DoubleValue Deserialize(IDataInputView source) => Deserialize(new DoubleValue(), source);

    public override DoubleValue Deserialize(DoubleValue reuse, IDataInputView source)
    {
        reuse.Read(source);
        return reuse;
    }

    public override void Copy(IDataInputView source, IDataOutputView target) =>
        target.WriteDouble(source.ReadDouble());

    public override TypeSerializerSnapshot<DoubleValue> SnapshotConfiguration() =>
        new DoubleValueSerializerSnapshot();

    // ------------------------------------------------------------------------

    /// <summary>Serializer configuration snapshot for compatibility and format evolution.</summary>
    public sealed class DoubleValueSerializerSnapshot : SimpleTypeSerializerSnapshot<DoubleValue>
    {
        public DoubleValueSerializerSnapshot()
            : base(() => Instance)
        {
        }
    }
}
