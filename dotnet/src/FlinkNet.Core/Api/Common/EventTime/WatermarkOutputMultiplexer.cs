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

/// <summary>
/// A <see cref="WatermarkOutputMultiplexer"/> combines the watermark (and idleness) updates of multiple
/// partitions/shards/splits into one combined watermark update and forwards it to an underlying
/// <see cref="IWatermarkOutput"/>.
///
/// <para>A multiplexed output can either be immediate or deferred. Watermark updates on an immediate output
/// will potentially directly affect the combined watermark state, which will be forwarded to the underlying
/// output immediately. Watermark updates on a deferred output will only update an internal state but not
/// directly update the combined watermark state. Only when <see cref="OnPeriodicEmit"/> is called will the
/// deferred updates be combined and forwarded to the underlying output.</para>
///
/// <para>For registering a new multiplexed output, you must first call
/// <see cref="RegisterNewOutput(string)"/> and then call <see cref="GetImmediateOutput"/> or
/// <see cref="GetDeferredOutput"/> with the same output ID. You can get both an immediate and deferred output
/// for a given output ID, you can also call the getters multiple times.</para>
///
/// <para><b>WARNING:</b> This class is not thread safe.</para>
/// </summary>
[Internal]
public class WatermarkOutputMultiplexer
{
    /// <summary>The <see cref="IWatermarkOutput"/> that we use to emit our multiplexed watermark updates. We
    /// assume that outside code holds a coordinating lock so we don't lock in this class when accessing this
    /// <see cref="IWatermarkOutput"/>.</summary>
    private readonly IWatermarkOutput _underlyingOutput;

    /// <summary>Map view, to allow finding them when requesting the <see cref="IWatermarkOutput"/> for a
    /// given id.</summary>
    private readonly Dictionary<string, CombinedWatermarkStatus.PartialWatermark> _watermarkPerOutputId = [];

    private readonly CombinedWatermarkStatus _combinedWatermarkStatus = new();

    /// <summary>Creates a new <see cref="WatermarkOutputMultiplexer"/> that emits combined updates to the
    /// given <see cref="IWatermarkOutput"/>.</summary>
    public WatermarkOutputMultiplexer(IWatermarkOutput underlyingOutput)
    {
        _underlyingOutput = underlyingOutput;
    }

    /// <summary>Registers a new multiplexed output, which creates internal states for that output. Its ID can
    /// be used to get a deferred or immediate <see cref="IWatermarkOutput"/> for that output.</summary>
    /// <exception cref="InvalidOperationException">If there already is an output with this ID.</exception>
    public void RegisterNewOutput(string id, IWatermarkUpdateListener onWatermarkUpdate)
    {
        var outputState = new CombinedWatermarkStatus.PartialWatermark(onWatermarkUpdate);
        if (!_watermarkPerOutputId.TryAdd(id, outputState))
        {
            throw new InvalidOperationException($"Already contains an output for ID {id}");
        }
        _combinedWatermarkStatus.Add(outputState);
    }

    /// <summary>Registers a new multiplexed output with a no-op listener.</summary>
    /// <inheritdoc cref="RegisterNewOutput(string, IWatermarkUpdateListener)" path="/exception"/>
    public void RegisterNewOutput(string id)
    {
        RegisterNewOutput(id, new NoOpWatermarkUpdateListener());
    }

    /// <returns>Whether there was an output with this ID.</returns>
    public bool UnregisterOutput(string id)
    {
        if (!_watermarkPerOutputId.Remove(id, out CombinedWatermarkStatus.PartialWatermark? output))
        {
            return false;
        }
        _combinedWatermarkStatus.Remove(output);
        return true;
    }

    /// <summary>
    /// Returns an immediate <see cref="IWatermarkOutput"/> for the given output ID.
    ///
    /// <para>See <see cref="WatermarkOutputMultiplexer"/> for a description of immediate and deferred
    /// outputs.</para>
    /// </summary>
    /// <exception cref="ArgumentException">If there is no output with this ID.</exception>
    public IWatermarkOutput GetImmediateOutput(string outputId) =>
        new ImmediateOutput(this, GetOutputState(outputId));

    /// <summary>
    /// Returns a deferred <see cref="IWatermarkOutput"/> for the given output ID.
    ///
    /// <para>See <see cref="WatermarkOutputMultiplexer"/> for a description of immediate and deferred
    /// outputs.</para>
    /// </summary>
    /// <exception cref="ArgumentException">If there is no output with this ID.</exception>
    public IWatermarkOutput GetDeferredOutput(string outputId) =>
        new DeferredOutput(GetOutputState(outputId));

    private CombinedWatermarkStatus.PartialWatermark GetOutputState(string outputId) =>
        _watermarkPerOutputId.TryGetValue(
            outputId, out CombinedWatermarkStatus.PartialWatermark? outputState)
            ? outputState
            : throw new ArgumentException($"no output registered under id {outputId}", nameof(outputId));

    /// <summary>Tells the <see cref="WatermarkOutputMultiplexer"/> to combine all outstanding deferred
    /// watermark updates and possibly emit a new update to the underlying
    /// <see cref="IWatermarkOutput"/>.</summary>
    public void OnPeriodicEmit()
    {
        UpdateCombinedWatermark();
    }

    /// <summary>
    /// Checks whether we need to update the combined watermark. Should be called when a newly emitted
    /// per-output watermark is higher than the max so far or if we need to combine the deferred per-output
    /// updates.
    ///
    /// <para>It also handles scenarios where both emitting a watermark and entering the idle state occur
    /// within the same invocation.</para>
    /// </summary>
    private void UpdateCombinedWatermark()
    {
        if (_combinedWatermarkStatus.UpdateCombinedWatermark())
        {
            _underlyingOutput.EmitWatermark(new Watermark(_combinedWatermarkStatus.CombinedWatermark));
        }

        if (_combinedWatermarkStatus.IsIdle)
        {
            _underlyingOutput.MarkIdle();
        }
    }

    /// <summary>A callback for propagating changes to split based watermarks.</summary>
    [Internal]
    public interface IWatermarkUpdateListener
    {
        /// <summary>Called when the watermark increases.</summary>
        void OnWatermarkUpdate(long watermark);

        /// <summary>Called when the idle state changes.</summary>
        void OnIdleUpdate(bool idle);
    }

    /// <summary>Updating the state of an immediate output can possible lead to a combined watermark update to
    /// the underlying <see cref="IWatermarkOutput"/>.</summary>
    private sealed class ImmediateOutput(
        WatermarkOutputMultiplexer multiplexer, CombinedWatermarkStatus.PartialWatermark state)
        : IWatermarkOutput
    {
        public void EmitWatermark(Watermark watermark)
        {
            long timestamp = watermark.Timestamp;
            bool wasUpdated = state.SetWatermark(timestamp);

            // if it's higher than the max watermark so far we might have to update the
            // combined watermark
            if (wasUpdated && timestamp > multiplexer._combinedWatermarkStatus.CombinedWatermark)
            {
                multiplexer.UpdateCombinedWatermark();
            }
        }

        public void MarkIdle()
        {
            state.SetIdle(true);

            // this can always lead to an advancing watermark. We don't know if this output
            // was holding back the watermark or not.
            multiplexer.UpdateCombinedWatermark();
        }

        public void MarkActive()
        {
            state.SetIdle(false);

            // stop potentially automatic advancing of the watermark
            multiplexer.UpdateCombinedWatermark();
        }
    }

    /// <summary>Updating the state of a deferred output will never lead to a combined watermark update. Only
    /// when <see cref="WatermarkOutputMultiplexer.OnPeriodicEmit"/> is called will the deferred updates be
    /// combined into a potential combined update of the underlying
    /// <see cref="IWatermarkOutput"/>.</summary>
    private sealed class DeferredOutput(CombinedWatermarkStatus.PartialWatermark state) : IWatermarkOutput
    {
        public void EmitWatermark(Watermark watermark)
        {
            state.SetWatermark(watermark.Timestamp);
        }

        public void MarkIdle()
        {
            state.SetIdle(true);
        }

        public void MarkActive()
        {
            state.SetIdle(false);
        }
    }

    /// <summary>A No-op implementation of <see cref="IWatermarkUpdateListener"/>.</summary>
    [Internal]
    public sealed class NoOpWatermarkUpdateListener : IWatermarkUpdateListener
    {
        public void OnWatermarkUpdate(long watermark)
        {
        }

        public void OnIdleUpdate(bool idle)
        {
        }
    }
}
