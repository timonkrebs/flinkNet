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

using FlinkNet.Tests.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Tests.TestUtils;

namespace FlinkNet.Tests.Streaming.Runtime.Tasks;

/// <summary>The inputs and outputs of a task that is tested.</summary>
/// <param name="environment">The environment of the task.</param>
/// <param name="inputGates">The inputs of the task.</param>
/// <param name="outputs">Get what the task sends.</param>
public abstract class StreamTaskTestHarness(
    TestEnvironment environment,
    IReadOnlyList<StreamTestSingleInputGate> inputGates,
    IReadOnlyList<List<object>> outputs)
{
    private readonly bool[] _inputGateEnded = new bool[inputGates.Count];

    public TestEnvironment Environment { get; } = environment;

    public TestTaskStateManager TaskStateManager => (TestTaskStateManager)Environment.TaskStateManager;

    public IReadOnlyList<StreamTestSingleInputGate> InputGates { get; } = inputGates;

    /// <summary>Everything that the task has sent to each of its outputs. This contains StreamRecords and
    /// Events interleaved.</summary>
    public IReadOnlyList<List<object>> Outputs { get; } = outputs;

    /// <summary>Everything that the task has sent to its first output.</summary>
    public List<object> Output => Outputs[0];

    /// <summary>Notifies all inputs of their end.</summary>
    /// <param name="emitEndOfData">Whether the inputs have sent all their data. Otherwise, the tasks before
    /// this one have been stopped.</param>
    public void EndInput(bool emitEndOfData = true)
    {
        for (int i = 0; i < _inputGateEnded.Length; i++)
        {
            EndInput(i, emitEndOfData);
        }
    }

    /// <summary>Notifies an input of its end.</summary>
    public void EndInput(int gate, bool emitEndOfData)
    {
        if (!_inputGateEnded[gate])
        {
            InputGates[gate].EndInput(emitEndOfData);
            _inputGateEnded[gate] = true;
        }
    }
}
