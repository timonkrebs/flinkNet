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
using FlinkNet.Streaming.Api.Operators;

namespace FlinkNet.Streaming.Runtime.Io;

/// <summary>This handler is mainly used for selecting the next available input index in
/// <see cref="StreamMultipleInputProcessor"/>.</summary>
[Internal]
public class MultipleInputSelectionHandler
{
    /// <summary>With 64 inputs, the calculation of the mask with all inputs would overflow.</summary>
    public const int MaxSupportedInputCount = 63;

    private readonly IInputSelectable? _inputSelectable;

    private readonly long _allSelectedMask;

    private long _selectedInputsMask = InputSelection.All.InputMask;

    private long _availableInputsMask;

    private long _notFinishedInputsMask;

    private long _dataFinishedButNotPartition;

    private bool _drainOnEndOfData = true;

    private OperatingMode _operatingMode;

    private enum OperatingMode
    {
        NoInputSelectable,
        InputSelectablePresentNoDataInputsFinished,
        InputSelectablePresentSomeDataInputsFinished,
        AllDataInputsFinished,
    }

    /// <param name="inputSelectable">Selects the inputs to read, or null to read all of them.</param>
    /// <param name="inputCount">The number of inputs.</param>
    public MultipleInputSelectionHandler(IInputSelectable? inputSelectable, int inputCount)
    {
        CheckSupportedInputCount(inputCount);
        _inputSelectable = inputSelectable;
        _allSelectedMask = (1L << inputCount) - 1;
        _availableInputsMask = _allSelectedMask;
        _notFinishedInputsMask = _allSelectedMask;
        _operatingMode = inputSelectable is null
            ? OperatingMode.NoInputSelectable
            : OperatingMode.InputSelectablePresentNoDataInputsFinished;
    }

    public static void CheckSupportedInputCount(int inputCount)
    {
        if (inputCount > MaxSupportedInputCount)
        {
            throw new ArgumentException(
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"Only up to {MaxSupportedInputCount} inputs are supported at once, while encountered "
                        + $"{inputCount}"));
        }
    }

    public DataInputStatus UpdateStatusAndSelection(DataInputStatus inputStatus, int inputIndex)
    {
        switch (inputStatus)
        {
            case DataInputStatus.MoreAvailable:
                NextSelection();
                if (!CheckBitMask(_availableInputsMask, inputIndex))
                {
                    throw new InvalidOperationException("An input with data has to be available.");
                }

                return DataInputStatus.MoreAvailable;
            case DataInputStatus.NothingAvailable:
                SetUnavailableInput(inputIndex);
                break;
            case DataInputStatus.Stopped:
                _drainOnEndOfData = false;
                goto case DataInputStatus.EndOfData;
            case DataInputStatus.EndOfData:
                _dataFinishedButNotPartition = SetBitMask(_dataFinishedButNotPartition, inputIndex);
                UpdateModeOnEndOfData();
                break;
            case DataInputStatus.EndOfInput:
                _dataFinishedButNotPartition = UnsetBitMask(_dataFinishedButNotPartition, inputIndex);
                _notFinishedInputsMask = UnsetBitMask(_notFinishedInputsMask, inputIndex);
                break;
            default:
                throw new NotSupportedException("Unsupported inputStatus = " + inputStatus);
        }

        NextSelection();
        return CalculateOverallStatus(inputStatus);
    }

    private void UpdateModeOnEndOfData()
    {
        bool allDataInputsFinished =
            ((_dataFinishedButNotPartition | ~_notFinishedInputsMask) & _allSelectedMask)
                == _allSelectedMask;
        if (allDataInputsFinished)
        {
            _operatingMode = OperatingMode.AllDataInputsFinished;
        }
        else if (_operatingMode == OperatingMode.InputSelectablePresentNoDataInputsFinished)
        {
            _operatingMode = OperatingMode.InputSelectablePresentSomeDataInputsFinished;
        }
    }

    private DataInputStatus CalculateOverallStatus(DataInputStatus updatedStatus)
    {
        if (AreAllInputsFinished())
        {
            return DataInputStatus.EndOfInput;
        }

        // PORT NOTE: Java only checks for END_OF_DATA. If the last input is STOPPED, the task never learns
        // that it has to stop. It then neither stops its timers nor tells the next tasks about it.
        if (updatedStatus is DataInputStatus.EndOfData or DataInputStatus.Stopped
            && AreAllDataInputsFinished())
        {
            return _drainOnEndOfData ? DataInputStatus.EndOfData : DataInputStatus.Stopped;
        }

        if (IsAnyInputAvailable())
        {
            return DataInputStatus.MoreAvailable;
        }

        if ((_selectedInputsMask & _notFinishedInputsMask) == 0)
        {
            throw new IOException("Can not make a progress: all selected inputs are already finished");
        }

        return DataInputStatus.NothingAvailable;
    }

    internal void NextSelection() =>
        _selectedInputsMask = _operatingMode switch
        {
            OperatingMode.InputSelectablePresentNoDataInputsFinished =>
                _inputSelectable!.NextSelection().InputMask,
            OperatingMode.InputSelectablePresentSomeDataInputsFinished =>
                (_inputSelectable!.NextSelection().InputMask | _dataFinishedButNotPartition)
                    & _allSelectedMask,
            _ => InputSelection.All.InputMask,
        };

    internal int SelectNextInputIndex(int lastReadInputIndex) =>
        InputSelection.FairSelectNextIndex(
            _selectedInputsMask, _availableInputsMask & _notFinishedInputsMask, lastReadInputIndex);

    internal bool ShouldSetAvailableForAnotherInput() =>
        (_selectedInputsMask & _allSelectedMask & ~_availableInputsMask) != 0;

    internal void SetAvailableInput(int inputIndex) =>
        _availableInputsMask = SetBitMask(_availableInputsMask, inputIndex);

    internal void SetUnavailableInput(int inputIndex) =>
        _availableInputsMask = UnsetBitMask(_availableInputsMask, inputIndex);

    internal bool IsAnyInputAvailable() =>
        (_selectedInputsMask & _availableInputsMask & _notFinishedInputsMask) != 0;

    internal bool IsInputSelected(int inputIndex) => CheckBitMask(_selectedInputsMask, inputIndex);

    public bool IsInputFinished(int inputIndex) => !CheckBitMask(_notFinishedInputsMask, inputIndex);

    public bool AreAllInputsFinished() => _notFinishedInputsMask == 0;

    public bool AreAllDataInputsFinished() => _operatingMode == OperatingMode.AllDataInputsFinished;

    private static long SetBitMask(long mask, int inputIndex) => mask | (1L << inputIndex);

    private static long UnsetBitMask(long mask, int inputIndex) => mask & ~(1L << inputIndex);

    private static bool CheckBitMask(long mask, int inputIndex) => (mask & (1L << inputIndex)) != 0;
}
