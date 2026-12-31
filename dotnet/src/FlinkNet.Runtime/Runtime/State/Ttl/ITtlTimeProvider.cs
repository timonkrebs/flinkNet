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

namespace FlinkNet.Runtime.State.Ttl;

/// <summary>Provides time to TTL logic to judge about state expiration.</summary>
public interface ITtlTimeProvider
{
    /// <summary>The current time in milliseconds since 1970 (UTC).</summary>
    long CurrentTimestamp { get; }
}

/// <summary>The <see cref="Default"/> of <see cref="ITtlTimeProvider"/>.</summary>
public sealed class TtlTimeProvider : ITtlTimeProvider
{
    /// <summary>Provides the time of this machine.</summary>
    public static readonly ITtlTimeProvider Default = new TtlTimeProvider();

    private TtlTimeProvider()
    {
    }

    public long CurrentTimestamp => DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
}
