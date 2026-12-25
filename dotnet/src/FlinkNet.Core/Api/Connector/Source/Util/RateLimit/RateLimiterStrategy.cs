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

namespace FlinkNet.Api.Connector.Source.Util.RateLimit;

/// <summary>
/// Creates the common strategies to limit the rate of a source.
///
/// <para>A strategy does not depend on the splits of the source. The compiler converts an
/// <see cref="IRateLimiterStrategy{TSplit}"/> for every <see cref="ISourceSplit"/> into one for the splits of
/// a certain source, if these are a class.</para>
/// </summary>
[PublicEvolving]
public static class RateLimiterStrategy
{
    /// <summary>
    /// Creates a strategy that is limiting the number of records per second.
    /// </summary>
    /// <param name="recordsPerSecond">The number of records produced per second. The actual number of
    /// produced records is subject to rounding due to dividing the number of produced records among the
    /// parallel instances.</param>
    public static IRateLimiterStrategy<ISourceSplit> PerSecond(double recordsPerSecond) =>
        new DelegateStrategy(parallelism => new PerSecondRateLimiter(recordsPerSecond / parallelism));

    /// <summary>
    /// Creates a strategy that is limiting the number of records per checkpoint.
    /// </summary>
    /// <param name="recordsPerCheckpoint">The number of records produced per checkpoint. This value has to
    /// be greater or equal to parallelism. The actual number of produced records is subject to rounding due
    /// to dividing the number of produced records among the parallel instances.</param>
    public static IRateLimiterStrategy<ISourceSplit> PerCheckpoint(int recordsPerCheckpoint) =>
        new DelegateStrategy(
            parallelism =>
            {
                int recordsPerSubtask = recordsPerCheckpoint / parallelism;
                if (recordsPerSubtask <= 0)
                {
                    throw new ArgumentException(
                        "recordsPerCheckpoint has to be greater or equal to parallelism. "
                            + "Either decrease the parallelism or increase the number of "
                            + "recordsPerCheckpoint.");
                }
                return new GatedRateLimiter(recordsPerSubtask);
            });

    /// <summary>Creates a convenience strategy that is not limiting the records rate.</summary>
    public static IRateLimiterStrategy<ISourceSplit> NoOp() =>
        new DelegateStrategy(_ => new NoOpRateLimiter());

    private sealed class DelegateStrategy(Func<int, IRateLimiter<ISourceSplit>> createRateLimiter)
        : IRateLimiterStrategy<ISourceSplit>
    {
        public IRateLimiter<ISourceSplit> CreateRateLimiter(int parallelism) =>
            createRateLimiter(parallelism);
    }
}
