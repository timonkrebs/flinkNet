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

namespace FlinkNet.Api.Common.Accumulators;

/// <summary>An accumulator that finds the minimum <c>int</c> value.</summary>
[PublicEvolving]
public class IntMinimum(int value) : ISimpleAccumulator<int>
{
    public IntMinimum()
        : this(int.MaxValue)
    {
    }

    public int LocalValue { get; private set; } = value;

    public void Add(int value) => LocalValue = Math.Min(LocalValue, value);

    public void Merge(IAccumulator<int, int> other) => Add(other.LocalValue);

    public void ResetLocal() => LocalValue = int.MaxValue;

    public IntMinimum Clone() => new(LocalValue);

    IAccumulator<int, int> IAccumulator<int, int>.Clone() => Clone();

    public override string ToString() => "IntMinimum " + LocalValue.ToString(CultureInfo.InvariantCulture);
}
