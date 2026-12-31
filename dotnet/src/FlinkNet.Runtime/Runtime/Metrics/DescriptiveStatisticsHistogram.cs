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

using FlinkNet.Metrics;
using FlinkNet.Runtime.Concurrent;
using FlinkNet.Util.Concurrent;

namespace FlinkNet.Runtime.Metrics;

/// <summary>The <see cref="DescriptiveStatisticsHistogram"/> keeps the last values, and calculates the
/// statistics from them.</summary>
public class DescriptiveStatisticsHistogram : IHistogram
{
    private readonly object _lock = new();

    /// <summary>The last values. Once it is full, the oldest value is replaced.</summary>
    private readonly double[] _values;

    private int _nextPosition;

    private long _elementsSeen;

    /// <param name="windowSize">the number of values to keep</param>
    public DescriptiveStatisticsHistogram(int windowSize) => _values = new double[windowSize];

    public long Count
    {
        get
        {
            using (Synchronized.On(_lock))
            {
                return _elementsSeen;
            }
        }
    }

    public void Update(long value)
    {
        using (Synchronized.On(_lock))
        {
            _values[_nextPosition] = value;
            _nextPosition = (_nextPosition + 1) % _values.Length;
            _elementsSeen++;
        }
    }

    public HistogramStatistics GetStatistics()
    {
        using (Synchronized.On(_lock))
        {
            return new DescriptiveStatisticsHistogramStatistics(
                _values[..(int)Math.Min(_elementsSeen, _values.Length)]);
        }
    }
}
