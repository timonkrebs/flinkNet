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

/// <summary>An accumulator that sums up <c>double</c> values.</summary>
[PublicEvolving]
public class DoubleCounter(double value) : ISimpleAccumulator<double>
{
    public DoubleCounter()
        : this(0)
    {
    }

    public double LocalValue { get; private set; } = value;

    public void Add(double value) => LocalValue += value;

    public void Merge(IAccumulator<double, double> other) => Add(other.LocalValue);

    public void ResetLocal() => LocalValue = 0;

    public DoubleCounter Clone() => new(LocalValue);

    IAccumulator<double, double> IAccumulator<double, double>.Clone() => Clone();

    public override string ToString() => "DoubleCounter " + JavaPrimitives.ToString(LocalValue);
}
