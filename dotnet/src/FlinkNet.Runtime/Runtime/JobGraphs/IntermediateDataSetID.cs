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

using FlinkNet.Util;

namespace FlinkNet.Runtime.JobGraphs;

/// <summary>Id identifying <c>IntermediateDataSet</c>.</summary>
public class IntermediateDataSetID : AbstractID
{
    /// <summary>Creates an new random intermediate data set ID.</summary>
    public IntermediateDataSetID()
    {
    }

    public IntermediateDataSetID(JobVertexID sourceId, int edgeId)
        : base(sourceId.UpperPart + edgeId, sourceId.LowerPart + edgeId)
    {
    }

    /// <summary>Creates a new intermediate data set ID with the bytes of the given ID.</summary>
    /// <param name="from">The ID to create this ID from.</param>
    public IntermediateDataSetID(AbstractID from)
        : base(from)
    {
    }
}
