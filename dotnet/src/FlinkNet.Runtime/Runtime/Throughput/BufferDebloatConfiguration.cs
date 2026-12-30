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

using FlinkNet.Configuration;

namespace FlinkNet.Runtime.Throughput;

/// <summary>Configuration for <see cref="BufferDebloater"/>.</summary>
public sealed class BufferDebloatConfiguration
{
    private BufferDebloatConfiguration(
        bool isEnabled,
        TimeSpan targetTotalTime,
        int startingBufferSize,
        int maxBufferSize,
        int minBufferSize,
        int bufferDebloatThresholdPercentages,
        int numberOfSamples)
    {
        // Right now the buffer size can not be grater than integer max value according to
        // MemorySegment and buffer implementation.
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxBufferSize);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(minBufferSize);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(numberOfSamples);
        ArgumentOutOfRangeException.ThrowIfLessThan(maxBufferSize, minBufferSize);
        ArgumentOutOfRangeException.ThrowIfLessThan(targetTotalTime, TimeSpan.FromMilliseconds(1));
        ArgumentOutOfRangeException.ThrowIfGreaterThan(startingBufferSize, maxBufferSize);
        ArgumentOutOfRangeException.ThrowIfLessThan(startingBufferSize, minBufferSize);

        IsEnabled = isEnabled;
        TargetTotalTime = targetTotalTime;
        StartingBufferSize = startingBufferSize;
        MaxBufferSize = maxBufferSize;
        MinBufferSize = minBufferSize;
        BufferDebloatThresholdPercentages = bufferDebloatThresholdPercentages;
        NumberOfSamples = numberOfSamples;
    }

    public bool IsEnabled { get; }

    public TimeSpan TargetTotalTime { get; }

    public int StartingBufferSize { get; }

    public int MaxBufferSize { get; }

    public int MinBufferSize { get; }

    public int BufferDebloatThresholdPercentages { get; }

    public int NumberOfSamples { get; }

    public static BufferDebloatConfiguration FromConfiguration(IReadableConfig config) =>
        new(
            config.Get(TaskManagerOptions.BufferDebloatEnabled),
            config.Get(TaskManagerOptions.BufferDebloatTarget),
            GetSize(config, TaskManagerOptions.StartingMemorySegmentSize),
            GetSize(config, TaskManagerOptions.MemorySegmentSize),
            GetSize(config, TaskManagerOptions.MinMemorySegmentSize),
            config.Get(TaskManagerOptions.BufferDebloatThresholdPercentages),
            config.Get(TaskManagerOptions.BufferDebloatSamples));

    private static int GetSize(IReadableConfig config, ConfigOption<MemorySize> option) =>
        checked((int)config.Get(option)!.Bytes);
}
