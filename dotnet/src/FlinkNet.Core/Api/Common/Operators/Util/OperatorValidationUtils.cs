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

namespace FlinkNet.Api.Common.Operators.Util;

/// <summary>Utils for checking operators' resource and parallelism settings.</summary>
public static class OperatorValidationUtils
{
    public static void ValidateParallelism(int parallelism, bool canBeParallel = true)
    {
        if (!canBeParallel && parallelism != 1)
        {
            throw new ArgumentException("The parallelism of non parallel operator must be 1.");
        }
        if (parallelism <= 0 && parallelism != ExecutionConfig.ParallelismDefault)
        {
            throw new ArgumentException(
                "The parallelism of an operator must be at least 1, or ExecutionConfig.ParallelismDefault"
                    + " (use system default).");
        }
    }

    public static void ValidateMaxParallelism(int maxParallelism, bool canBeParallel) =>
        ValidateMaxParallelism(maxParallelism, int.MaxValue, canBeParallel);

    public static void ValidateMaxParallelism(
        int maxParallelism, int upperBound = int.MaxValue, bool canBeParallel = true)
    {
        if (maxParallelism <= 0)
        {
            throw new ArgumentException("The maximum parallelism must be greater than 0.");
        }
        if (!canBeParallel && maxParallelism != 1)
        {
            throw new ArgumentException("The maximum parallelism of non parallel operator must be 1.");
        }
        if (maxParallelism > upperBound)
        {
            throw new ArgumentException(
                $"Maximum parallelism must be between 1 and {upperBound}. Found: {maxParallelism}");
        }
    }

    public static void ValidateResources(ResourceSpec resources) =>
        ArgumentNullException.ThrowIfNull(resources);

    public static void ValidateMinAndPreferredResources(
        ResourceSpec minResources, ResourceSpec preferredResources)
    {
        ArgumentNullException.ThrowIfNull(minResources);
        ArgumentNullException.ThrowIfNull(preferredResources);
        if (!minResources.LessThanOrEqual(preferredResources))
        {
            throw new ArgumentException(
                "The resources must be either both UNKNOWN or both not UNKNOWN. If not UNKNOWN,"
                    + " the preferred resources must be greater than or equal to the min resources.");
        }
    }
}
