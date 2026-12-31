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
using FlinkNet.Metrics;
using FlinkNet.Runtime.Concurrent;
using FlinkNet.Util.Clocks;
using FlinkNet.Util.Concurrent;

namespace FlinkNet.Runtime.Metrics;

/// <summary>
/// <see cref="TimerGauge"/> measures how much time is spent in a given state, with entry into that state
/// being signaled by <see cref="MarkStart"/>. Measuring is stopped by <see cref="MarkEnd"/>. This class in
/// particularly takes care of the case, when <see cref="Update"/> is called when some measurement started but
/// has not yet finished. For example even if next <see cref="MarkEnd"/> call is expected to happen in a
/// couple of hours, the returned value will account for this ongoing measurement.
/// </summary>
public class TimerGauge : IGauge<long>, IView
{
    private const int DefaultTimeSpanInSeconds = 60;

    private readonly object _lock = new();

    private readonly Clock _clock;

    private readonly List<IStartStopListener> _startStopListeners = [];

    /// <summary>Circular array containing the history of values.</summary>
    private readonly long[] _values;

    /// <summary>The index in the array for the current time.</summary>
    private int _idx;

    private bool _fullWindow;

    private long _currentValue;

    private long _currentCount;

    private long _currentMeasurementStartTs;

    /// <summary>This differ from the start of the current measurement that it is bumped on every
    /// <see cref="Update"/> call, while the start always marks the last <see cref="MarkStart"/>
    /// call.</summary>
    private long _currentUpdateTs;

    private long _previousMaxSingleMeasurement;

    private long _currentMaxSingleMeasurement;

    private long _accumulatedCount;

    /// <param name="clock">the clock to measure with, or null for the clock of the system</param>
    /// <param name="timeSpanInSeconds">The time-span over which the average is calculated.</param>
    public TimerGauge(Clock? clock = null, int timeSpanInSeconds = DefaultTimeSpanInSeconds)
    {
        _clock = clock ?? SystemClock.Instance;
        int numValues = Math.Max(timeSpanInSeconds / IView.UpdateIntervalSeconds, 1);
        _values = new long[numValues];
    }

    /// <returns>the longest marked period as measured by the given TimerGauge. For example the longest
    /// consecutive back pressured period.</returns>
    public long MaxSingleMeasurement
    {
        get
        {
            using (Synchronized.On(_lock))
            {
                return _previousMaxSingleMeasurement;
            }
        }
    }

    /// <returns>the accumulated period by the given TimerGauge.</returns>
    public long AccumulatedCount
    {
        get
        {
            using (Synchronized.On(_lock))
            {
                return _accumulatedCount;
            }
        }
    }

    [VisibleForTesting]
    public long Count
    {
        get
        {
            using (Synchronized.On(_lock))
            {
                return _currentCount;
            }
        }
    }

    public bool IsMeasuring
    {
        get
        {
            using (Synchronized.On(_lock))
            {
                return _currentMeasurementStartTs != 0;
            }
        }
    }

    public void RegisterListener(IStartStopListener listener)
    {
        using (Synchronized.On(_lock))
        {
            if (_currentMeasurementStartTs != 0)
            {
                listener.MarkStart();
            }
            _startStopListeners.Add(listener);
        }
    }

    public void UnregisterListener(IStartStopListener listener)
    {
        using (Synchronized.On(_lock))
        {
            if (_currentMeasurementStartTs != 0)
            {
                listener.MarkEnd();
            }
            _startStopListeners.Remove(listener);
        }
    }

    public void MarkStart()
    {
        using (Synchronized.On(_lock))
        {
            if (_currentMeasurementStartTs != 0)
            {
                return;
            }
            _currentUpdateTs = _clock.AbsoluteTimeMillis();
            _currentMeasurementStartTs = _currentUpdateTs;
            foreach (IStartStopListener listener in _startStopListeners)
            {
                listener.MarkStart();
            }
        }
    }

    public void MarkEnd()
    {
        using (Synchronized.On(_lock))
        {
            if (_currentMeasurementStartTs == 0)
            {
                return;
            }
            long now = _clock.AbsoluteTimeMillis();
            long currentMeasurement = now - _currentMeasurementStartTs;
            long currentIncrement = now - _currentUpdateTs;
            _currentCount += currentIncrement;
            _accumulatedCount += currentIncrement;
            _currentMaxSingleMeasurement = Math.Max(_currentMaxSingleMeasurement, currentMeasurement);
            _currentUpdateTs = 0;
            _currentMeasurementStartTs = 0;
            foreach (IStartStopListener listener in _startStopListeners)
            {
                listener.MarkEnd();
            }
        }
    }

    public void Update()
    {
        using (Synchronized.On(_lock))
        {
            if (_currentMeasurementStartTs != 0)
            {
                long now = _clock.AbsoluteTimeMillis();
                // we adding to the current count only the time elapsed since last MarkStart or Update call
                _currentCount += now - _currentUpdateTs;
                _accumulatedCount += now - _currentUpdateTs;
                _currentUpdateTs = now;
                // on the other hand, max measurement has to be always checked against last MarkStart call
                _currentMaxSingleMeasurement =
                    Math.Max(_currentMaxSingleMeasurement, now - _currentMeasurementStartTs);
            }
            UpdateCurrentValue();
            _previousMaxSingleMeasurement = _currentMaxSingleMeasurement;
            _currentCount = 0;
            _currentMaxSingleMeasurement = 0;
        }
    }

    private void UpdateCurrentValue()
    {
        if (_idx == _values.Length - 1)
        {
            _fullWindow = true;
        }
        _values[_idx] = _currentCount;
        _idx = (_idx + 1) % _values.Length;

        int maxIndex = _fullWindow ? _values.Length : _idx;
        long totalTime = 0;
        for (int i = 0; i < maxIndex; i++)
        {
            totalTime += _values[i];
        }

        _currentValue = Math.Clamp(totalTime / (IView.UpdateIntervalSeconds * maxIndex), 0, 1000);
    }

    public long GetValue()
    {
        using (Synchronized.On(_lock))
        {
            return _currentValue;
        }
    }

    /// <summary>
    /// Listens for <see cref="TimerGauge.MarkStart"/> and <see cref="TimerGauge.MarkEnd"/> events.
    ///
    /// <para>Beware! As it is right now, <see cref="IStartStopListener"/> is notified under the
    /// <see cref="TimerGauge"/>'s lock, so those callbacks should be very short, without long call stacks
    /// that acquire more locks. Otherwise, a potential for deadlocks can be introduced.</para>
    /// </summary>
    public interface IStartStopListener
    {
        void MarkStart();

        void MarkEnd();
    }
}
