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

/// <summary>Type serializer for the mutable <see cref="BooleanValue"/>, with the same wire format as
/// the serializer of the primitive.</summary>
[Internal]
public sealed class BooleanValueSerializer : TypeSerializerSingleton<BooleanValue>
{
    /// <summary>Sharable instance of the BooleanValueSerializer.</summary>
    public static readonly BooleanValueSerializer Instance = new();

    public override bool IsImmutableType => false;

    public override BooleanValue CreateInstance() => new();

    public override BooleanValue Copy(BooleanValue from) => Copy(from, new BooleanValue());

    public override BooleanValue Copy(BooleanValue from, BooleanValue reuse)
    {
        reuse.SetValue(from.GetValue());
        return reuse;
    }

    public override int Length => 1;

    public override void Serialize(BooleanValue record, IDataOutputView target) => record.Write(target);

    public override BooleanValue Deserialize(IDataInputView source) => Deserialize(new BooleanValue(), source);

    public override BooleanValue Deserialize(BooleanValue reuse, IDataInputView source)
    {
        reuse.Read(source);
        return reuse;
    }

    public override void Copy(IDataInputView source, IDataOutputView target) =>
        target.WriteBoolean(source.ReadBoolean());

    public override TypeSerializerSnapshot<BooleanValue> SnapshotConfiguration() =>
        new BooleanValueSerializerSnapshot();

    // ------------------------------------------------------------------------

    /// <summary>Serializer configuration snapshot for compatibility and format evolution.</summary>
    public sealed class BooleanValueSerializerSnapshot : SimpleTypeSerializerSnapshot<BooleanValue>
    {
        public BooleanValueSerializerSnapshot()
            : base(() => Instance)
        {
        }
    }
}
