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

using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Runtime.StreamRecords;

namespace FlinkNet.Tests.Streaming.Runtime.Tasks;

using IProcessingTimeService = FlinkNet.Streaming.Runtime.Tasks.IProcessingTimeService;

/// <summary>A test operator class implementing <see cref="IBoundedMultiInput"/>.</summary>
public sealed class TestBoundedTwoInputOperator(string name)
    : AbstractStreamOperator<string>, ITwoInputStreamOperator<string, string, string>, IBoundedMultiInput
{
    public void ProcessElement1(StreamRecord<string> element) =>
        Output.Collect(element.Replace($"[{name}-1]: {element.Value}"));

    public void ProcessElement2(StreamRecord<string> element) =>
        Output.Collect(element.Replace($"[{name}-2]: {element.Value}"));

    public void EndInput(int inputId) => Emit($"[{name}-{inputId}]: End of input");

    public override void Finish()
    {
        IProcessingTimeService timeService = ProcessingTimeService;
        timeService.RegisterTimer(
            timeService.GetCurrentProcessingTime(), _ => Emit($"[{name}]: Timer registered in finish"));
        Emit($"[{name}]: Finish");
        base.Finish();
    }

    private void Emit(string message) => Output.Collect(new StreamRecord<string>(message));
}
