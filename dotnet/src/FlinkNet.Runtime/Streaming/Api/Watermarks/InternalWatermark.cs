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

using System.Globalization;
using FlinkNet.Annotations;

namespace FlinkNet.Streaming.Api.Watermarks;

/// <summary>The <see cref="Watermark"/> that contains extra information to be used internally.</summary>
[Internal]
public sealed class InternalWatermark(long timestamp, int subpartitionIndex) : Watermark(timestamp)
{
    public int SubpartitionIndex { get; } = subpartitionIndex;

    // ------------------------------------------------------------------------

    public override bool Equals(object? obj) =>
        base.Equals(obj) && ((InternalWatermark)obj!).SubpartitionIndex == SubpartitionIndex;

    public override int GetHashCode() => HashCode.Combine(base.GetHashCode(), SubpartitionIndex);

    public override string ToString() =>
        string.Create(CultureInfo.InvariantCulture, $"InternalWatermark @ {Timestamp} {SubpartitionIndex}");
}
