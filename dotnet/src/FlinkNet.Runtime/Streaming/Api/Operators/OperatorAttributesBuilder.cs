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

namespace FlinkNet.Streaming.Api.Operators;

/// <summary>The builder class for <see cref="OperatorAttributes"/>.</summary>
[Experimental]
public class OperatorAttributesBuilder
{
    private bool _outputOnlyAfterEndOfStream;
    private bool _internalSorterSupported;

    /// <summary>Set to true if and only if the operator only emits records after all its inputs have ended.
    /// If it is not set, the default value false is used.</summary>
    public OperatorAttributesBuilder SetOutputOnlyAfterEndOfStream(bool outputOnlyAfterEndOfStream)
    {
        _outputOnlyAfterEndOfStream = outputOnlyAfterEndOfStream;
        return this;
    }

    public OperatorAttributesBuilder SetInternalSorterSupported(bool internalSorterSupported)
    {
        _internalSorterSupported = internalSorterSupported;
        return this;
    }

    public OperatorAttributes Build() => new(_outputOnlyAfterEndOfStream, _internalSorterSupported);
}
