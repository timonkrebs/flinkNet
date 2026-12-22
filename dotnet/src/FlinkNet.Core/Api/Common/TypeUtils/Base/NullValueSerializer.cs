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

/// <summary>Type serializer for <see cref="NullValue"/>. A NullValue carries no information, so it
/// takes no bytes at all (unlike <see cref="NullValue.Write"/>, which writes a placeholder).</summary>
[Internal]
public sealed class NullValueSerializer : TypeSerializerSingleton<NullValue>
{
    /// <summary>Sharable instance of the NullValueSerializer.</summary>
    public static readonly NullValueSerializer Instance = new();

    public override bool IsImmutableType => false;

    public override NullValue CreateInstance() => NullValue.GetInstance();

    public override NullValue Copy(NullValue from) => NullValue.GetInstance();

    public override NullValue Copy(NullValue from, NullValue reuse) => NullValue.GetInstance();

    public override int Length => 0;

    public override void Serialize(NullValue record, IDataOutputView target)
    {
    }

    public override NullValue Deserialize(IDataInputView source) => NullValue.GetInstance();

    public override NullValue Deserialize(NullValue reuse, IDataInputView source) =>
        NullValue.GetInstance();

    public override void Copy(IDataInputView source, IDataOutputView target)
    {
    }

    public override TypeSerializerSnapshot<NullValue> SnapshotConfiguration() =>
        new NullValueSerializerSnapshot();

    // ------------------------------------------------------------------------

    /// <summary>Serializer configuration snapshot for compatibility and format evolution.</summary>
    public sealed class NullValueSerializerSnapshot : SimpleTypeSerializerSnapshot<NullValue>
    {
        public NullValueSerializerSnapshot()
            : base(() => Instance)
        {
        }
    }
}
