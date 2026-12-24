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

namespace FlinkNet.Api.Common.EventTime;

/// <summary>A supplier for timestamp assigners. With the supplier, a strategy can create a new
/// <see cref="ITimestampAssigner{T}"/> wherever it is used.</summary>
/// <typeparam name="T">The type of the elements to which the assigner assigns timestamps.</typeparam>
[PublicEvolving]
public interface ITimestampAssignerSupplier<T>
{
    /// <summary>Instantiates an <see cref="ITimestampAssigner{T}"/>.</summary>
    ITimestampAssigner<T> CreateTimestampAssigner(TimestampAssignerSupplier.IContext context);
}
