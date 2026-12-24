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

namespace FlinkNet.Api.Common.EventTime;

/// <summary>Represents combined value and status of a watermark for a set number of input partial
/// watermarks.</summary>
[Internal]
public sealed class IndexedCombinedWatermarkStatus
{
    private readonly CombinedWatermarkStatus _combinedWatermarkStatus = new();

    private readonly CombinedWatermarkStatus.PartialWatermark[] _partialWatermarks;

    private IndexedCombinedWatermarkStatus(int inputsCount)
    {
        _partialWatermarks = new CombinedWatermarkStatus.PartialWatermark[inputsCount];
        for (int i = 0; i < inputsCount; i++)
        {
            _partialWatermarks[i] = new CombinedWatermarkStatus.PartialWatermark(
                new WatermarkOutputMultiplexer.NoOpWatermarkUpdateListener());
            _combinedWatermarkStatus.Add(_partialWatermarks[i]);
        }
    }

    public static IndexedCombinedWatermarkStatus ForInputsCount(int inputsCount) => new(inputsCount);

    public long CombinedWatermark => _combinedWatermarkStatus.CombinedWatermark;

    public bool IsIdle => _combinedWatermarkStatus.IsIdle;

    /// <summary>Updates the value for the given partial watermark. Can update both the global idleness as
    /// well as the combined watermark value.</summary>
    /// <returns>true, if the combined watermark value changed. The global idleness needs to be checked
    /// separately via <see cref="IsIdle"/></returns>
    public bool UpdateWatermark(int index, long timestamp)
    {
        GetPartialWatermark(index).SetWatermark(timestamp);
        return _combinedWatermarkStatus.UpdateCombinedWatermark();
    }

    /// <summary>Updates the idleness for the given partial watermark. Can update both the global idleness as
    /// well as the combined watermark value.</summary>
    /// <returns>true, if the combined watermark value changed. The global idleness needs to be checked
    /// separately via <see cref="IsIdle"/></returns>
    public bool UpdateStatus(int index, bool idle)
    {
        GetPartialWatermark(index).SetIdle(idle);
        return _combinedWatermarkStatus.UpdateCombinedWatermark();
    }

    private CombinedWatermarkStatus.PartialWatermark GetPartialWatermark(int index)
    {
        if (index >= _partialWatermarks.Length)
        {
            throw new ArgumentException(
                $"There is no input {index}, only {_partialWatermarks.Length} inputs", nameof(index));
        }
        return _partialWatermarks[index];
    }
}
