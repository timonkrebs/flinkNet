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

namespace FlinkNet.Api.Common.Operators;

/// <summary>Reports that two keys do not have the same types, see
/// <see cref="Keys.AreCompatible"/>.</summary>
[Internal]
public class IncompatibleKeysException : Exception
{
    public const string SizeMismatchMessage = "The number of specified keys is different.";

    public IncompatibleKeysException(string message)
        : base(message)
    {
    }

    public IncompatibleKeysException(TypeInformation typeInformation, TypeInformation typeInformation2)
        : base($"{typeInformation} and {typeInformation2} are not compatible")
    {
    }
}
