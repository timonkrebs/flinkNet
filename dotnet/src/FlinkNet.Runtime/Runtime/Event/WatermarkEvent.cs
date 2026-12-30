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
using FlinkNet.Api.Common.Watermarks;
using FlinkNet.Core.Memory;

namespace FlinkNet.Runtime.Event;

/// <summary>This event wraps the <see cref="IWatermark"/>, it is used in propagate <see cref="IWatermark"/>
/// between shuffle components, and should not be visible to operators and functions.</summary>
[Internal]
public sealed class WatermarkEvent : RuntimeEvent
{
    private const int TagLongGeneralizedWatermark = 0;
    private const int TagBoolGeneralizedWatermark = 1;

    private IWatermark? _watermark;

    /// <summary>Creates an event that is filled by <see cref="Read"/>.</summary>
    public WatermarkEvent()
    {
    }

    public WatermarkEvent(IWatermark watermark, bool isAligned)
    {
        ArgumentNullException.ThrowIfNull(watermark);
        _watermark = watermark;
        IsAligned = isAligned;
    }

    public IWatermark Watermark =>
        _watermark ?? throw new InvalidOperationException("The watermark has not been read yet.");

    public bool IsAligned { get; private set; }

    public override void Write(IDataOutputView output)
    {
        // write watermark identifier
        output.WriteUTF(Watermark.Identifier);

        // write align flag
        output.WriteBoolean(IsAligned);

        // write watermark class tag
        // write watermark value
        if (Watermark is LongWatermark longWatermark)
        {
            output.WriteInt(TagLongGeneralizedWatermark);
            output.WriteLong(longWatermark.Value);
        }
        else if (Watermark is BoolWatermark boolWatermark)
        {
            output.WriteInt(TagBoolGeneralizedWatermark);
            output.WriteBoolean(boolWatermark.Value);
        }
        else
        {
            throw new ArgumentException("Unsupported watermark type: " + Watermark.GetType());
        }
    }

    public override void Read(IDataInputView input)
    {
        // read watermark identifier
        string identifier = input.ReadUTF();

        // read align flag
        IsAligned = input.ReadBoolean();

        // read watermark class tag
        int watermarkTypeTag = input.ReadInt();

        // read watermark value
        _watermark = watermarkTypeTag switch
        {
            TagLongGeneralizedWatermark => new LongWatermark(input.ReadLong(), identifier),
            TagBoolGeneralizedWatermark => new BoolWatermark(input.ReadBoolean(), identifier),
            _ => throw new ArgumentException("Unknown watermark class tag: " + watermarkTypeTag),
        };
    }

    public override bool Equals(object? obj) =>
        obj is WatermarkEvent that && IsAligned == that.IsAligned && Equals(_watermark, that._watermark);

    public override int GetHashCode() => HashCode.Combine(_watermark, IsAligned);

    public override string ToString() =>
        "WatermarkEvent{"
            + "watermarkElement="
            + _watermark
            + ", isAligned="
            + (IsAligned ? "true" : "false")
            + '}';
}
