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
/// A factory for <see cref="IRateLimiter{TSplit}"/>s which apply rate-limiting to a source sub-task. The
/// static class <see cref="RateLimiterStrategy"/> has the common ones.
/// </summary>
/// <typeparam name="TSplit">The type of the source splits.</typeparam>
[PublicEvolving]
public interface IRateLimiterStrategy<in TSplit>
    where TSplit : ISourceSplit
{
    /// <summary>Creates an <see cref="IRateLimiter{TSplit}"/> that limits the rate of records going through.
    /// When there is parallelism, the limiting rate is evenly reduced per subtask, such that all the
    /// sub-tasks limiting rates equals the cumulative limiting rate.</summary>
    IRateLimiter<TSplit> CreateRateLimiter(int parallelism);
}
