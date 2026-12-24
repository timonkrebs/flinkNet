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
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;

namespace FlinkNet.Api.Common.Functions;

/// <summary>A factory for <see cref="TypeSerializer{T}"/> implementations.</summary>
[Internal]
public interface ISerializerFactory
{
    /// <summary>Creates a serializer for the specified type of data.</summary>
    /// <param name="typeInformation">the type of data that the serializer will be used to serialize or
    /// deserialize</param>
    /// <returns>an instance of a class that implements the <see cref="TypeSerializer{T}"/>
    /// class</returns>
    TypeSerializer<T> CreateSerializer<T>(TypeInformation<T> typeInformation);
}
