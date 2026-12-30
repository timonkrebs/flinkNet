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
using Microsoft.Extensions.Logging;

namespace FlinkNet.Runtime.Throughput;

/// <summary>Class for automatic calculation of the buffer size based on the current throughput and
/// configuration.</summary>
public class BufferDebloater
{
    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(BufferDebloater));

    private const long MillisInSecond = 1000;

    private readonly string _owningTaskName;
    private readonly int _gateIndex;
    private readonly long _targetTotalTime;
    private readonly int _maxBufferSize;
    private readonly int _minBufferSize;
    private readonly double _bufferDebloatThresholdFactor;
    private readonly BufferSizeEMA _bufferSizeEMA;

    public BufferDebloater(
        string owningTaskName,
        int gateIndex,
        long targetTotalTime,
        int maxBufferSize,
        int minBufferSize,
        int bufferDebloatThresholdPercentages,
        long numberOfSamples)
        : this(
            owningTaskName,
            gateIndex,
            targetTotalTime,
            maxBufferSize,
            maxBufferSize,
            minBufferSize,
            bufferDebloatThresholdPercentages,
            numberOfSamples)
    {
    }

    public BufferDebloater(
        string owningTaskName,
        int gateIndex,
        long targetTotalTime,
        int startingBufferSize,
        int maxBufferSize,
        int minBufferSize,
        int bufferDebloatThresholdPercentages,
        long numberOfSamples)
    {
        _owningTaskName = owningTaskName;
        _gateIndex = gateIndex;
        _targetTotalTime = targetTotalTime;
        _maxBufferSize = maxBufferSize;
        _minBufferSize = minBufferSize;
        _bufferDebloatThresholdFactor = bufferDebloatThresholdPercentages / 100.0;
        LastBufferSize = startingBufferSize;
        _bufferSizeEMA = new BufferSizeEMA(startingBufferSize, maxBufferSize, minBufferSize, numberOfSamples);

        Log.LogDebug(
            "{TaskName}: Buffer debloater init settings: gateIndex={GateIndex}, "
                + "targetTotalTime={TargetTotalTime}, maxBufferSize={MaxBufferSize}, "
                + "minBufferSize={MinBufferSize}, bufferDebloatThresholdPercentages={ThresholdPercentages}, "
                + "numberOfSamples={NumberOfSamples}",
            owningTaskName,
            gateIndex,
            targetTotalTime,
            maxBufferSize,
            minBufferSize,
            bufferDebloatThresholdPercentages,
            numberOfSamples);
    }

    public int LastBufferSize { get; private set; }

    public TimeSpan LastEstimatedTimeToConsumeBuffers { get; private set; }

    /// <returns>the new size of the buffers, or null if the size does not have to be changed</returns>
    public int? RecalculateBufferSize(long currentThroughput, int buffersInUse)
    {
        int actualBuffersInUse = Math.Max(1, buffersInUse);
        long desiredTotalBufferSizeInBytes = currentThroughput * _targetTotalTime / MillisInSecond;

        int newSize = _bufferSizeEMA.CalculateBufferSize(desiredTotalBufferSizeInBytes, actualBuffersInUse);

        // PORT NOTE: Java multiplies the first two numbers as int, which overflows if there are buffers for
        // more than 2 GB.
        LastEstimatedTimeToConsumeBuffers = TimeSpan.FromMilliseconds(
            (long)newSize * actualBuffersInUse * MillisInSecond / Math.Max(1, currentThroughput));

        bool skipUpdate = SkipUpdate(newSize);

        Log.LogDebug(
            "{TaskName}: Buffer size recalculation: gateIndex={GateIndex}, currentSize={CurrentSize}, "
                + "newSize={NewSize}, instantThroughput={Throughput}, desiredBufferSize={DesiredSize}, "
                + "buffersInUse={BuffersInUse}, estimatedTimeToConsumeBuffers={EstimatedTime}, "
                + "announceNewSize={AnnounceNewSize}",
            _owningTaskName,
            _gateIndex,
            LastBufferSize,
            newSize,
            currentThroughput,
            desiredTotalBufferSizeInBytes,
            buffersInUse,
            LastEstimatedTimeToConsumeBuffers,
            !skipUpdate);

        // Skip update if the new value pretty close to the old one.
        if (skipUpdate)
        {
            return null;
        }

        LastBufferSize = newSize;
        return newSize;
    }

    [VisibleForTesting]
    internal bool SkipUpdate(int newSize)
    {
        if (newSize == LastBufferSize)
        {
            return true;
        }

        // According to logic of this class newSize can not be less than min or greater than max
        // buffer size but if considering this method independently the behaviour for the small or
        // big value should be the same as for min and max buffer size correspondingly.
        if (newSize <= _minBufferSize || newSize >= _maxBufferSize)
        {
            return false;
        }

        int delta = (int)(LastBufferSize * _bufferDebloatThresholdFactor);
        return Math.Abs(newSize - LastBufferSize) < delta;
    }
}
