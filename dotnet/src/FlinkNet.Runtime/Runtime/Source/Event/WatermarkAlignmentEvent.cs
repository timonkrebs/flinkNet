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

using FlinkNet.Runtime.Operators.Coordination;

namespace FlinkNet.Runtime.Source.Event;

/// <summary>Signals source operators the maximum watermark that emitted records can have.</summary>
/// <param name="MaxWatermark">The timestamp of the watermark.</param>
public sealed record WatermarkAlignmentEvent(long MaxWatermark) : IOperatorEvent
{
    /// <summary>true, because even if lost, <see cref="WatermarkAlignmentEvent"/> will be sent again, and it
    /// doesn't hold any critical information that could lead to a data loss.</summary>
    public bool IsLossTolerant => true;
}
