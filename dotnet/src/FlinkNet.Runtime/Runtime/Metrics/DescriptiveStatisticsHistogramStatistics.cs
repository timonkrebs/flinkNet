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

namespace FlinkNet.Runtime.Metrics;

/// <summary>
/// Histogram statistics implementation returned by <see cref="DescriptiveStatisticsHistogram"/>.
///
/// <para>PORT NOTE: Java uses the library Commons Math, whose algorithms are implemented here.</para>
/// </summary>
public class DescriptiveStatisticsHistogramStatistics : HistogramStatistics
{
    private readonly double[] _values;

    private double[]? _sortedValues;

    /// <param name="values">the values, which must not change anymore</param>
    public DescriptiveStatisticsHistogramStatistics(double[] values)
    {
        _values = values;
        Mean = StdDev = double.NaN;
        if (values.Length == 0)
        {
            return;
        }

        // the algorithm of Welford
        double mean = 0;
        double squaredDeviations = 0;
        double min = double.NaN;
        double max = double.NaN;
        for (int i = 0; i < values.Length; i++)
        {
            double deviation = values[i] - mean;
            double weightedDeviation = deviation / (i + 1);
            mean += weightedDeviation;
            squaredDeviations += i * deviation * weightedDeviation;
            min = i == 0 ? values[i] : Math.Min(min, values[i]);
            max = i == 0 ? values[i] : Math.Max(max, values[i]);
        }
        Mean = mean;
        StdDev = values.Length == 1 ? 0 : Math.Sqrt(squaredDeviations / (values.Length - 1.0));
        Min = ToLong(min);
        Max = ToLong(max);
    }

    public override long[] Values => Array.ConvertAll(_values, ToLong);

    public override int Size => _values.Length;

    public override double Mean { get; }

    public override double StdDev { get; }

    public override long Max { get; }

    public override long Min { get; }

    /// <inheritdoc/>
    /// <exception cref="ArgumentOutOfRangeException">If the quantile is not in (0, 1].</exception>
    public override double GetQuantile(double quantile)
    {
        double percentile = quantile * 100;
        if (!(percentile > 0 && percentile <= 100))
        {
            throw new ArgumentOutOfRangeException(
                nameof(quantile), quantile, "The quantile must be greater than 0 and not greater than 1.");
        }

        _sortedValues ??= Sort(_values);
        int length = _sortedValues.Length;
        if (length == 0)
        {
            return double.NaN;
        }

        // the values are the quantiles 1/(n+1) to n/(n+1), with a linear interpolation between them
        double fraction = percentile / 100;
        double position = fraction == 1 ? length : fraction * (length + 1);
        if (position < 1)
        {
            return _sortedValues[0];
        }
        if (position >= length)
        {
            return _sortedValues[length - 1];
        }
        int index = (int)position;
        double lower = _sortedValues[index - 1];
        double upper = _sortedValues[index];
        return lower + ((position - index) * (upper - lower));
    }

    private static double[] Sort(double[] values)
    {
        double[] sorted = [.. values];
        Array.Sort(sorted);
        return sorted;
    }

    /// <summary>The largest numbers of a long aren't exact as a double, and can be too large
    /// afterwards.</summary>
    private static long ToLong(double value) => value >= long.MaxValue ? long.MaxValue : (long)value;
}
