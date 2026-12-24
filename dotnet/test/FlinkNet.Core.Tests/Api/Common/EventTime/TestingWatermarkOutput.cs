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

using FlinkNet.Api.Common.EventTime;

namespace FlinkNet.Tests.Api.Common.EventTime;

/// <summary>A testing implementation of <see cref="IWatermarkOutput"/>.</summary>
internal sealed class TestingWatermarkOutput : IWatermarkOutput
{
    public Watermark? LastWatermark { get; private set; }

    public bool IsIdle { get; private set; }

    /// <summary>All calls so far: <c>5</c> for a watermark, <c>idle</c> and <c>active</c>.</summary>
    public List<string> Calls { get; } = [];

    public void EmitWatermark(Watermark watermark)
    {
        LastWatermark = watermark;
        IsIdle = false;
        Calls.Add($"{watermark.Timestamp}");
    }

    public void MarkIdle()
    {
        IsIdle = true;
        Calls.Add("idle");
    }

    public void MarkActive()
    {
        IsIdle = false;
        Calls.Add("active");
    }
}
