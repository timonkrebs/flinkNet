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

namespace FlinkNet.Api.Common.TypeUtils.Base;

/// <summary>
/// Type serializer for <see cref="TimeSpan"/>.
///
/// <para>PORT NOTE: has no counterpart in Java, where Flink uses Kryo for a <c>Duration</c>. The format is
/// that of a <c>long</c> with the number of ticks, each of which is 100 ns.</para>
/// </summary>
[Internal]
public sealed class TimeSpanSerializer : TypeSerializerSingleton<TimeSpan>
{
    /// <summary>Sharable instance of the TimeSpanSerializer.</summary>
    public static readonly TimeSpanSerializer Instance = new();

    public override bool IsImmutableType => true;

    public override TimeSpan CreateInstance() => TimeSpan.Zero;

    public override TimeSpan Copy(TimeSpan from) => from;

    public override TimeSpan Copy(TimeSpan from, TimeSpan reuse) => from;

    public override int Length => 8;

    public override void Serialize(TimeSpan record, IDataOutputView target) => target.WriteLong(record.Ticks);

    public override TimeSpan Deserialize(IDataInputView source) => new(source.ReadLong());

    public override TimeSpan Deserialize(TimeSpan reuse, IDataInputView source) => Deserialize(source);

    public override void Copy(IDataInputView source, IDataOutputView target) =>
        target.WriteLong(source.ReadLong());

    public override TypeSerializerSnapshot<TimeSpan> SnapshotConfiguration() =>
        new TimeSpanSerializerSnapshot();

    // ------------------------------------------------------------------------

    /// <summary>Serializer configuration snapshot for compatibility and format evolution.</summary>
    public sealed class TimeSpanSerializerSnapshot : SimpleTypeSerializerSnapshot<TimeSpan>
    {
        public TimeSpanSerializerSnapshot()
            : base(() => Instance)
        {
        }
    }
}
