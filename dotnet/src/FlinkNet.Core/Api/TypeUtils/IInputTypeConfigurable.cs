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

namespace FlinkNet.Api.TypeUtils;

/// <summary>
/// Output formats and stream operators can implement this interface to be configured with the data type they
/// will operate on.
/// </summary>
[Public]
public interface IInputTypeConfigurable
{
    /// <summary>Method that is called before the program runs. May be used to configure the output format or
    /// the operator based on the data type.</summary>
    /// <param name="type">The data type of the input.</param>
    /// <param name="executionConfig">The execution config for this parallel execution.</param>
    void SetInputType(TypeInformation type, ExecutionConfig executionConfig);
}
