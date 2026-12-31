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
using FlinkNet.Api.Common;
using FlinkNet.Api.Common.TypeInfo;

namespace FlinkNet.Streaming.Api.Operators;

/// <summary>
/// Stream operators can implement this interface if they need access to the output type information at
/// <c>StreamGraph</c> generation. This can be useful for cases where the output type is specified by the
/// returns method and, thus, after the stream operator has been created.
/// </summary>
/// <typeparam name="TOut">The output type of the operator.</typeparam>
[PublicEvolving]
public interface IOutputTypeConfigurable<TOut>
{
    /// <summary>
    /// Is called when the <c>StreamGraph</c> is generated. The method is called with the output
    /// <see cref="TypeInformation"/> which is also used for the <c>StreamTask</c> output serializer.
    /// </summary>
    /// <param name="outTypeInfo">Output type information of the <c>StreamTask</c></param>
    /// <param name="executionConfig">Execution configuration</param>
    void SetOutputType(TypeInformation<TOut> outTypeInfo, ExecutionConfig executionConfig);
}
