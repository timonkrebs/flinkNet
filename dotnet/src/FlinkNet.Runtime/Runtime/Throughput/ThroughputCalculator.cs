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

using FlinkNet.Util.Clocks;

namespace FlinkNet.Runtime.Throughput;

/// <summary>Class for measuring the throughput based on incoming data size and measurement period.</summary>
public class ThroughputCalculator(Clock clock)
{
    private const long NotTracked = -1;

    private const long MillisInSecond = 1000;

    private long _currentThroughput;

    private long _currentAccumulatedDataSize;

    private long _currentMeasurementTime;

    private long _measurementStartTime = NotTracked;

    public void IncomingDataSize(long receivedDataSize)
    {
        // Force resuming measurement.
        ResumeMeasurement();
        _currentAccumulatedDataSize += receivedDataSize;
    }

    /// <summary>Mark when the time should not be taken into account.</summary>
    public void PauseMeasurement()
    {
        if (_measurementStartTime != NotTracked)
        {
            _currentMeasurementTime += clock.AbsoluteTimeMillis() - _measurementStartTime;
        }
        _measurementStartTime = NotTracked;
    }

    /// <summary>Mark when the time should be included to the throughput calculation.</summary>
    public void ResumeMeasurement()
    {
        if (_measurementStartTime == NotTracked)
        {
            _measurementStartTime = clock.AbsoluteTimeMillis();
        }
    }

    /// <returns>Calculated throughput based on the collected data for the last period.</returns>
    public virtual long CalculateThroughput()
    {
        if (_measurementStartTime != NotTracked)
        {
            long absoluteTimeMillis = clock.AbsoluteTimeMillis();
            _currentMeasurementTime += absoluteTimeMillis - _measurementStartTime;
            _measurementStartTime = absoluteTimeMillis;
        }

        long throughput = CalculateThroughput(_currentAccumulatedDataSize, _currentMeasurementTime);

        _currentAccumulatedDataSize = _currentMeasurementTime = 0;

        return throughput;
    }

    public long CalculateThroughput(long dataSize, long time)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(dataSize);
        ArgumentOutOfRangeException.ThrowIfNegative(time);

        if (time != 0)
        {
            _currentThroughput = InstantThroughput(dataSize, time);
        }
        return _currentThroughput;
    }

    internal static long InstantThroughput(long dataSize, long time) =>
        (long)((double)dataSize / time * MillisInSecond);
}
