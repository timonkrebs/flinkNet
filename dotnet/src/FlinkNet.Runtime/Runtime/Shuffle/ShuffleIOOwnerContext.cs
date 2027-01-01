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

using FlinkNet.Metrics;
using FlinkNet.Runtime.ExecutionGraphs;

namespace FlinkNet.Runtime.Shuffle;

/// <summary>Context of shuffle input/output owner used to create partitions or gates belonging to the
/// owner.</summary>
public class ShuffleIOOwnerContext
{
    public ShuffleIOOwnerContext(
        string ownerName,
        ExecutionAttemptID executionAttemptID,
        IMetricGroup parentGroup,
        IMetricGroup outputGroup,
        IMetricGroup inputGroup)
    {
        ArgumentNullException.ThrowIfNull(ownerName);
        ArgumentNullException.ThrowIfNull(executionAttemptID);
        ArgumentNullException.ThrowIfNull(parentGroup);
        ArgumentNullException.ThrowIfNull(outputGroup);
        ArgumentNullException.ThrowIfNull(inputGroup);
        OwnerName = ownerName;
        ExecutionAttemptID = executionAttemptID;
        ParentGroup = parentGroup;
        OutputGroup = outputGroup;
        InputGroup = inputGroup;
    }

    /// <summary>The name of the owner, used for logs.</summary>
    public string OwnerName { get; }

    /// <summary>The execution attempt of the producer or consumer.</summary>
    public ExecutionAttemptID ExecutionAttemptID { get; }

    /// <summary>The parent of the shuffle specific metric groups.</summary>
    public IMetricGroup ParentGroup { get; }

    public IMetricGroup OutputGroup { get; }

    public IMetricGroup InputGroup { get; }
}
