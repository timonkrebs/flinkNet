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

/// <summary>A <see cref="CombinedWatermarkStatus"/> combines the watermark (and idleness) updates of multiple
/// partitions/shards/splits into one combined watermark.</summary>
[Internal]
internal sealed class CombinedWatermarkStatus
{
    /// <summary>List of all watermark outputs, for efficient access.</summary>
    private readonly List<PartialWatermark> _partialWatermarks = [];

    /// <summary>The combined watermark over the per-output watermarks.</summary>
    public long CombinedWatermark { get; private set; } = long.MinValue;

    public bool IsIdle { get; private set; }

    public bool Remove(PartialWatermark element) => _partialWatermarks.Remove(element);

    public void Add(PartialWatermark element)
    {
        _partialWatermarks.Add(element);
    }

    /// <summary>
    /// Checks whether we need to update the combined watermark. It can update the <see cref="IsIdle"/>
    /// status.
    ///
    /// <para><b>NOTE:</b> The logic here should be kept in sync with <c>StatusWatermarkValve</c>.</para>
    /// </summary>
    /// <returns>true, if the combined watermark changed</returns>
    public bool UpdateCombinedWatermark()
    {
        // if we don't have any outputs, we should not emit
        if (_partialWatermarks.Count == 0)
        {
            return false;
        }

        long maximumOverAllOutputs = long.MinValue;
        long minimumOverAllActiveOutputs = long.MaxValue;
        bool allIdle = true;

        foreach (PartialWatermark partialWatermark in _partialWatermarks)
        {
            long watermark = partialWatermark.Watermark;
            maximumOverAllOutputs = Math.Max(maximumOverAllOutputs, watermark);

            if (!partialWatermark.IsIdle)
            {
                minimumOverAllActiveOutputs = Math.Min(minimumOverAllActiveOutputs, watermark);
                allIdle = false;
            }
        }

        IsIdle = allIdle;

        // If all splits are idle, we should flush all watermarks, which effectively means emitting the
        // maximum watermark over all outputs.
        // Otherwise, there could be a race condition between splits when idleness is triggered.
        // E.g., split 1 of 2 emits 5 and goes into idle, split 2 of 2 emits 4 and goes into idle. If split 2
        // is idle first, watermark 5 wins. If split 1 is idle first, watermark 4 wins. But if both are idle,
        // we should conclude on 5.
        // Active splits should determine the progression of the watermark. Therefore, the minimum watermark
        // across all active splits takes precedence over that of idle splits.
        long combinedWatermark = allIdle ? maximumOverAllOutputs : minimumOverAllActiveOutputs;

        if (combinedWatermark > CombinedWatermark)
        {
            CombinedWatermark = combinedWatermark;
            return true;
        }
        return false;
    }

    /// <summary>Per-output watermark state.</summary>
    internal sealed class PartialWatermark
    {
        private readonly WatermarkOutputMultiplexer.IWatermarkUpdateListener _onWatermarkUpdate;

        public PartialWatermark(WatermarkOutputMultiplexer.IWatermarkUpdateListener onWatermarkUpdate)
        {
            _onWatermarkUpdate = onWatermarkUpdate;
        }

        /// <summary>The current watermark timestamp.</summary>
        public long Watermark { get; private set; } = long.MinValue;

        public bool IsIdle { get; private set; }

        /// <summary>
        /// Returns true if the watermark was advanced, that is if the new watermark is larger than the
        /// previous one.
        ///
        /// <para>Setting a watermark will clear the idleness flag.</para>
        /// </summary>
        public bool SetWatermark(long watermark)
        {
            SetIdle(false);
            if (watermark <= Watermark)
            {
                return false;
            }
            _onWatermarkUpdate.OnWatermarkUpdate(watermark);
            // the listener could have set a higher watermark
            Watermark = Math.Max(watermark, Watermark);
            return true;
        }

        public void SetIdle(bool idle)
        {
            IsIdle = idle;
            _onWatermarkUpdate.OnIdleUpdate(idle);
        }
    }
}
