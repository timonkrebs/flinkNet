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

/// <summary>A supplier for watermark generators. With the supplier, a strategy can create a new
/// <see cref="IWatermarkGenerator{T}"/> wherever it is used.</summary>
/// <typeparam name="T">The type of the events.</typeparam>
[PublicEvolving]
public interface IWatermarkGeneratorSupplier<T>
{
    /// <summary>Instantiates an <see cref="IWatermarkGenerator{T}"/>.</summary>
    IWatermarkGenerator<T> CreateWatermarkGenerator(WatermarkGeneratorSupplier.IContext context);
}
