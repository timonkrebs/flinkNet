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

using System.Globalization;
using FlinkNet.Annotations;

namespace FlinkNet.Api.Common.Resources;

/// <summary>Represents CPU resource.</summary>
[Internal]
public class CpuResource : Resource<CpuResource>
{
    /// <summary>The name of the resource. Java calls the constant <c>NAME</c>, which would hide
    /// <see cref="Resource{T}.Name"/> here.</summary>
    public const string ResourceName = "CPU";

    public CpuResource(double value)
        : base(ResourceName, value)
    {
    }

    private CpuResource(decimal value)
        : base(ResourceName, value)
    {
    }

    /// <inheritdoc/>
    protected override CpuResource Create(decimal value) => new(value);

    public string ToHumanReadableString() =>
        decimal.Round(Value, 2, MidpointRounding.AwayFromZero).ToString("0.00", CultureInfo.InvariantCulture)
            + " cores";
}
