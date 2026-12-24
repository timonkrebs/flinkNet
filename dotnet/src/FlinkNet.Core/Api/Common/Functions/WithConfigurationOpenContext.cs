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

namespace FlinkNet.Api.Common.Functions;

// inside the namespace, so that it hides the namespace FlinkNet.Configuration
using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>A special <see cref="IOpenContext"/> for passing configuration to udf.</summary>
[PublicEvolving]
public class WithConfigurationOpenContext(Configuration configuration) : IOpenContext
{
    public Configuration Configuration { get; } = configuration;
}
