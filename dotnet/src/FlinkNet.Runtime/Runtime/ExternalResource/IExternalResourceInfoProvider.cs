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

using System.Collections.Immutable;
using FlinkNet.Api.Common.ExternalResource;

namespace FlinkNet.Runtime.ExternalResource;

/// <summary>Provide the information of external resources.</summary>
public interface IExternalResourceInfoProvider
{
    /// <summary>Get the specific external resource information by the resourceName.</summary>
    /// <param name="resourceName">of the required external resource</param>
    /// <returns>information set of the external resource identified by the resourceName</returns>
    IReadOnlySet<IExternalResourceInfo> GetExternalResourceInfos(string resourceName);
}

/// <summary>The constant of Java's interface <c>ExternalResourceInfoProvider</c>.</summary>
public static class ExternalResourceInfoProvider
{
    public static readonly IExternalResourceInfoProvider NoExternalResources = new EmptyProvider();

    private sealed class EmptyProvider : IExternalResourceInfoProvider
    {
        public IReadOnlySet<IExternalResourceInfo> GetExternalResourceInfos(string resourceName) =>
            ImmutableHashSet<IExternalResourceInfo>.Empty;
    }
}
