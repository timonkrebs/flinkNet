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

namespace FlinkNet.Streaming.Api.Operators;

/// <summary>Snapshot class for the <see cref="TimerSerializer{TKey, TNamespace}"/>.</summary>
[Internal]
public class TimerSerializerSnapshot<TKey, TNamespace>
    : CompositeTypeSerializerSnapshot<
        TimerHeapInternalTimer<TKey, TNamespace>, TimerSerializer<TKey, TNamespace>>
{
    private const int SnapshotVersion = 2;

    /// <summary>Constructor for read instantiation.</summary>
    public TimerSerializerSnapshot()
    {
    }

    /// <summary>Constructor to create the snapshot for writing.</summary>
    public TimerSerializerSnapshot(TimerSerializer<TKey, TNamespace> timerSerializer)
        : base(timerSerializer)
    {
    }

    protected override int CurrentOuterSnapshotVersion => SnapshotVersion;

    protected override TimerSerializer<TKey, TNamespace> CreateOuterSerializerWithNestedSerializers(
        TypeSerializer[] nestedSerializers) =>
        new((TypeSerializer<TKey>)nestedSerializers[0], (TypeSerializer<TNamespace>)nestedSerializers[1]);

    protected override TypeSerializer[] GetNestedSerializers(
        TimerSerializer<TKey, TNamespace> outerSerializer) =>
        [outerSerializer.KeySerializer, outerSerializer.NamespaceSerializer];
}
