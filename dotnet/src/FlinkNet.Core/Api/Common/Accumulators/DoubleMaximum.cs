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
using FlinkNet.Util;

namespace FlinkNet.Api.Common.Accumulators;

/// <summary>An accumulator that finds the maximum <c>double</c> value.</summary>
[PublicEvolving]
public class DoubleMaximum(double value) : ISimpleAccumulator<double>
{
    public DoubleMaximum()
        : this(double.NegativeInfinity)
    {
    }

    public double LocalValue { get; private set; } = value;

    public void Add(double value) => LocalValue = Math.Max(LocalValue, value);

    public void Merge(IAccumulator<double, double> other) => Add(other.LocalValue);

    public void ResetLocal() => LocalValue = double.NegativeInfinity;

    public DoubleMaximum Clone() => new(LocalValue);

    IAccumulator<double, double> IAccumulator<double, double>.Clone() => Clone();

    public override string ToString() => "DoubleMaximum " + JavaPrimitives.ToString(LocalValue);
}
