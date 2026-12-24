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

using System.Globalization;
using FlinkNet.Annotations;
using FlinkNet.Util;

namespace FlinkNet.Api.Common.Accumulators;

/// <summary>
/// An accumulator that computes the average value. Input can be <c>long</c>, <c>int</c>, or
/// <c>double</c> and the result is <c>double</c>.
/// </summary>
[Public]
public class AverageAccumulator : ISimpleAccumulator<double>
{
    private long _count;

    private double _sum;

    public void Add(double value)
    {
        _count++;
        _sum += value;
    }

    public double LocalValue => _count == 0 ? 0.0 : _sum / _count;

    public void ResetLocal()
    {
        _count = 0;
        _sum = 0;
    }

    public void Merge(IAccumulator<double, double> other)
    {
        if (other is not AverageAccumulator average)
        {
            throw new ArgumentException("The merged accumulator must be AverageAccumulator.");
        }
        _count += average._count;
        _sum += average._sum;
    }

    public AverageAccumulator Clone() => new() { _count = _count, _sum = _sum };

    IAccumulator<double, double> IAccumulator<double, double>.Clone() => Clone();

    public override string ToString() =>
        "AverageAccumulator " + JavaPrimitives.ToString(LocalValue) + " for "
            + _count.ToString(CultureInfo.InvariantCulture) + " elements";
}
