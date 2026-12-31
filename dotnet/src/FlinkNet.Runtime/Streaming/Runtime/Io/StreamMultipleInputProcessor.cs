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
using FlinkNet.Runtime.Checkpoint.Channel;
using FlinkNet.Runtime.Io;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Util;

namespace FlinkNet.Streaming.Runtime.Io;

/// <summary>Input processor for operators with several inputs.</summary>
/// <param name="inputSelectionHandler">Selects the input to read next.</param>
/// <param name="inputProcessors">Process one input each.</param>
[Internal]
public sealed class StreamMultipleInputProcessor(
    MultipleInputSelectionHandler inputSelectionHandler, IStreamInputProcessor[] inputProcessors)
    : IStreamInputProcessor
{
    private readonly MultipleFuturesAvailabilityHelper _availabilityHelper = new(inputProcessors.Length);

    /// <summary>Always try to read from the first input.</summary>
    private int _lastReadInputIndex = 1;

    private bool _isPrepared;

    public Task GetAvailableFuture()
    {
        if (inputSelectionHandler.IsAnyInputAvailable() || inputSelectionHandler.AreAllInputsFinished())
        {
            return IAvailabilityProvider.Available;
        }

        _availabilityHelper.ResetToUnavailable();
        for (int index = 0; index < inputProcessors.Length; index++)
        {
            if (!inputSelectionHandler.IsInputFinished(index) && inputSelectionHandler.IsInputSelected(index))
            {
                _availabilityHelper.AnyOf(index, inputProcessors[index].GetAvailableFuture());
            }
        }

        return _availabilityHelper.GetAvailableFuture();
    }

    public DataInputStatus ProcessInput()
    {
        if (!_isPrepared)
        {
            // The first call to NextSelection() on the operator must be made after this operator is opened to
            // ensure that any changes about the input selection in its Open() method take effect. So this
            // preparation is not placed in the constructor.
            inputSelectionHandler.NextSelection();
            _isPrepared = true;
        }

        int readingInputIndex = SelectNextReadingInputIndex();
        if (readingInputIndex == InputSelection.NoneAvailable)
        {
            return DataInputStatus.NothingAvailable;
        }

        _lastReadInputIndex = readingInputIndex;
        DataInputStatus inputStatus = inputProcessors[readingInputIndex].ProcessInput();
        return inputSelectionHandler.UpdateStatusAndSelection(inputStatus, readingInputIndex);
    }

    public void Dispose() =>
        IOUtils.RunAll([.. inputProcessors.Select(input => (Action)input.Dispose)]);

    public Task PrepareSnapshot(IChannelStateWriter channelStateWriter, long checkpointId) =>
        Task.WhenAll(
            [.. inputProcessors.Select(input => input.PrepareSnapshot(channelStateWriter, checkpointId))]);

    private int SelectNextReadingInputIndex()
    {
        if (!inputSelectionHandler.IsAnyInputAvailable())
        {
            FullCheckAndSetAvailable();
        }

        int readingInputIndex = inputSelectionHandler.SelectNextInputIndex(_lastReadInputIndex);

        // to avoid starvation, if the input selection is ALL and availableInputsMask is not ALL, always try
        // to check and set the availability of another input
        if (readingInputIndex != InputSelection.NoneAvailable
            && inputSelectionHandler.ShouldSetAvailableForAnotherInput())
        {
            FullCheckAndSetAvailable();
        }

        return readingInputIndex;
    }

    private void FullCheckAndSetAvailable()
    {
        for (int index = 0; index < inputProcessors.Length; index++)
        {
            // TODO: IsAvailable() can be a costly operation (checking volatile). If one of the input is
            // constantly available and another is not, we will be checking this volatile once per every
            // record. This might be optimized to only check once per processed NetworkBuffer
            if (inputProcessors[index].IsAvailable())
            {
                inputSelectionHandler.SetAvailableInput(index);
            }
        }
    }
}
