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

using FlinkNet.Runtime.State;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Util;

namespace FlinkNet.Streaming.Api.Operators;

/// <summary>
/// The timer that a function is processing, as the function sees it in its context.
///
/// <para>PORT NOTE: Java repeats this code in the contexts of all operators.</para>
/// </summary>
/// <param name="output">The output of the operator.</param>
/// <typeparam name="TKey">The type of the keys.</typeparam>
internal sealed class FiringTimer<TKey>(IOutput output)
{
    private IInternalTimer<TKey, VoidNamespace>? _timer;

    private TimeDomain _timeDomain;

    public long Timestamp => GetTimer().Timestamp;

    public TKey Key => GetTimer().Key;

    public TimeDomain TimeDomain
    {
        get
        {
            GetTimer();
            return _timeDomain;
        }
    }

    /// <summary>Sets the timer. It is valid until <see cref="Clear"/> is called.</summary>
    public void Set(IInternalTimer<TKey, VoidNamespace> timer, TimeDomain timeDomain)
    {
        _timer = timer;
        _timeDomain = timeDomain;
    }

    public void Clear() => _timer = null;

    /// <summary>Emits a record with the timestamp of the timer to a side output.</summary>
    public void Output<TSide>(OutputTag<TSide> outputTag, TSide value)
    {
        ArgumentNullException.ThrowIfNull(outputTag);
        output.Collect(outputTag, new StreamRecord<TSide>(value, Timestamp));
    }

    private IInternalTimer<TKey, VoidNamespace> GetTimer() =>
        _timer ?? throw new InvalidOperationException(
            "The context is only valid while the function processes a timer.");
}
