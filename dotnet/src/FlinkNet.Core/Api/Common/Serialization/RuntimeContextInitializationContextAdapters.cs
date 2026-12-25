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
using FlinkNet.Api.Common.Functions;
using FlinkNet.Metrics;

namespace FlinkNet.Api.Common.Serialization;

/// <summary>A set of adapters between <see cref="IRuntimeContext"/> and
/// <see cref="DeserializationSchema.IInitializationContext"/> or
/// <see cref="SerializationSchema.IInitializationContext"/>.</summary>
[Internal]
public static class RuntimeContextInitializationContextAdapters
{
    public static DeserializationSchema.IInitializationContext DeserializationAdapter(
        IRuntimeContext runtimeContext, Func<IMetricGroup, IMetricGroup>? mapMetricGroup = null) =>
        new Adapter(runtimeContext, mapMetricGroup);

    public static SerializationSchema.IInitializationContext SerializationAdapter(
        IRuntimeContext runtimeContext, Func<IMetricGroup, IMetricGroup>? mapMetricGroup = null) =>
        new Adapter(runtimeContext, mapMetricGroup);

    private sealed class Adapter(
        IRuntimeContext runtimeContext, Func<IMetricGroup, IMetricGroup>? mapMetricGroup)
        : DeserializationSchema.IInitializationContext, SerializationSchema.IInitializationContext
    {
        public IMetricGroup GetMetricGroup()
        {
            IMetricGroup group = runtimeContext.GetMetricGroup();
            return mapMetricGroup is null ? group : mapMetricGroup(group);
        }
    }
}
