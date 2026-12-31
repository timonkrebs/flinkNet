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
using Microsoft.Extensions.Logging;

namespace FlinkNet.Streaming.Runtime.StreamRecords;

/// <summary>The builder class for <see cref="RecordAttributes"/>.</summary>
/// <param name="lastRecordAttributesOfInputs">
/// The last RecordAttributes received from each of the operator's inputs. Each input is corresponding to an
/// input edge of the job graph. When this list is not empty, it will be used to determine the default values
/// for those attributes that have not been explicitly set by caller.
/// </param>
[Experimental]
public class RecordAttributesBuilder(IReadOnlyList<RecordAttributes> lastRecordAttributesOfInputs)
{
    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(RecordAttributesBuilder));

    private bool? _isBacklog;

    public RecordAttributesBuilder SetBacklog(bool isBacklog)
    {
        _isBacklog = isBacklog;
        return this;
    }

    /// <summary>
    /// If any operator attribute is null, we will log it at DEBUG level and determine a non-null default
    /// value as described below.
    ///
    /// <para>Default value for backlog: if any element in lastRecordAttributesOfInputs has backlog=true, use
    /// true. Otherwise, use false.</para>
    /// </summary>
    public RecordAttributes Build()
    {
        if (_isBacklog is null)
        {
            bool defaultBacklog = lastRecordAttributesOfInputs.Any(attributes => attributes.IsBacklog);
            Log.LogDebug(
                "backlog is not set, set to {Backlog} from the last record attributes {LastAttributes}.",
                defaultBacklog,
                lastRecordAttributesOfInputs);
            _isBacklog = defaultBacklog;
        }

        return new RecordAttributes(_isBacklog.Value);
    }
}
