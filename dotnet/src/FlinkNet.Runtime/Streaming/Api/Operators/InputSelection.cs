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
using System.Numerics;
using FlinkNet.Annotations;

namespace FlinkNet.Streaming.Api.Operators;

/// <summary>Describe the input selection that stream operators want to read records.</summary>
[PublicEvolving]
public sealed class InputSelection
{
    public const int NoneAvailable = -1;

    private const long AllInputsMask = -1L;

    /// <summary>The <see cref="InputSelection"/> instance which indicates to select all inputs.</summary>
    public static readonly InputSelection All = new(AllInputsMask);

    /// <summary>The <see cref="InputSelection"/> instance which indicates to select the first
    /// input.</summary>
    public static readonly InputSelection First = new Builder().Select(1).Build();

    /// <summary>The <see cref="InputSelection"/> instance which indicates to select the second
    /// input.</summary>
    public static readonly InputSelection Second = new Builder().Select(2).Build();

    private InputSelection(long inputMask) => InputMask = inputMask;

    /// <summary>One bit for each selected input, or -1 if all inputs are selected.</summary>
    public long InputMask { get; }

    /// <summary>Tests if the input specified by <paramref name="inputId"/> is selected.</summary>
    /// <param name="inputId">The input id, see <see cref="Builder.Select"/>.</param>
    /// <returns><c>true</c> if the input is selected, <c>false</c> otherwise.</returns>
    public bool IsInputSelected(int inputId) => (InputMask & (1L << (inputId - 1))) != 0;

    /// <summary>Tests if all inputs are selected.</summary>
    /// <returns><c>true</c> if the input mask equals -1, <c>false</c> otherwise.</returns>
    public bool AreAllInputsSelected() => InputMask == AllInputsMask;

    /// <summary>
    /// Fairly select one of the two inputs for reading. When this selection includes two inputs and both
    /// inputs are available, alternately select one of them. Otherwise, select the available one of the
    /// selection, or return <see cref="NoneAvailable"/> to indicate no input is selected.
    ///
    /// <para>Note that this supports only two inputs for performance reasons.</para>
    /// </summary>
    /// <param name="availableInputsMask">The mask of all available inputs.</param>
    /// <param name="lastReadInputIndex">The index of last read input.</param>
    /// <returns>the index of the input for reading or <see cref="NoneAvailable"/> (if the selection is empty
    /// or its inputs are unavailable).</returns>
    public int FairSelectNextIndexOutOf2(int availableInputsMask, int lastReadInputIndex) =>
        FairSelectNextIndexOutOf2(unchecked((int)InputMask), availableInputsMask, lastReadInputIndex);

    /// <summary>
    /// Fairly select one of the two inputs for reading. When <paramref name="selectionMask"/> includes two
    /// inputs and both inputs are available, alternately select one of them. Otherwise, select the available
    /// one of <paramref name="selectionMask"/>, or return <see cref="NoneAvailable"/> to indicate no input is
    /// selected.
    ///
    /// <para>Note that this supports only two inputs for performance reasons.</para>
    /// </summary>
    /// <param name="selectionMask">The mask of inputs that are selected. Note -1 for this is interpreted as
    /// all of the 32 inputs are available.</param>
    /// <param name="availableInputsMask">The mask of all available inputs.</param>
    /// <param name="lastReadInputIndex">The index of last read input.</param>
    /// <returns>the index of the input for reading or <see cref="NoneAvailable"/> (if
    /// <paramref name="selectionMask"/> is empty or its inputs are unavailable).</returns>
    public static int FairSelectNextIndexOutOf2(
        int selectionMask, int availableInputsMask, int lastReadInputIndex)
    {
        int combineMask = availableInputsMask & selectionMask;
        return combineMask switch
        {
            3 => lastReadInputIndex == 0 ? 1 : 0,
            >= 0 and < 3 => combineMask - 1,
            _ => throw new NotSupportedException("Only two inputs are supported."),
        };
    }

    /// <summary>Fairly select one of the available inputs for reading.</summary>
    /// <param name="availableInputsMask">The mask of all available inputs. Note -1 for this is interpreted as
    /// all of the 64 inputs are available.</param>
    /// <param name="lastReadInputIndex">The index of last read input.</param>
    /// <returns>the index of the input for reading or <see cref="NoneAvailable"/> (if the selection is empty
    /// or its inputs are unavailable).</returns>
    public int FairSelectNextIndex(long availableInputsMask, int lastReadInputIndex) =>
        FairSelectNextIndex(InputMask, availableInputsMask, lastReadInputIndex);

    /// <summary>Fairly select one of the available inputs for reading.</summary>
    /// <param name="inputMask">The mask of inputs that are selected. Note -1 for this is interpreted as all
    /// of the 64 inputs are selected.</param>
    /// <param name="availableInputsMask">The mask of all available inputs. Note -1 for this is interpreted as
    /// all of the 64 inputs are available.</param>
    /// <param name="lastReadInputIndex">The index of last read input.</param>
    /// <returns>the index of the input for reading or <see cref="NoneAvailable"/> (if
    /// <paramref name="inputMask"/> is empty or its inputs are unavailable).</returns>
    public static int FairSelectNextIndex(long inputMask, long availableInputsMask, int lastReadInputIndex)
    {
        long combineMask = availableInputsMask & inputMask;
        if (combineMask == 0)
        {
            return NoneAvailable;
        }

        int nextReadInputIndex = SelectFirstBitRightFromNext(combineMask, lastReadInputIndex + 1);
        return nextReadInputIndex >= 0 ? nextReadInputIndex : SelectFirstBitRightFromNext(combineMask, 0);
    }

    private static int SelectFirstBitRightFromNext(long bits, int next)
    {
        if (next >= 64)
        {
            return NoneAvailable;
        }

        long remaining = bits >>> next;
        return remaining == 0 ? NoneAvailable : next + BitOperations.TrailingZeroCount(remaining);
    }

    public override bool Equals(object? obj) => obj is InputSelection that && InputMask == that.InputMask;

    public override int GetHashCode() => InputMask.GetHashCode();

    public override string ToString() => InputMask.ToString(CultureInfo.InvariantCulture);

    /// <summary>Utility class for creating <see cref="InputSelection"/>.</summary>
    public sealed class Builder
    {
        private long _inputMask;

        /// <summary>Returns a <see cref="Builder"/> that uses the input mask of the specified
        /// <paramref name="selection"/> as the initial mask.</summary>
        public static Builder From(InputSelection selection) => new() { _inputMask = selection.InputMask };

        /// <summary>Selects an input identified by the given <paramref name="inputId"/>.</summary>
        /// <param name="inputId">the input id numbered starting from 1 to 64, and `1` indicates the first
        /// input. Specially, `-1` indicates all inputs.</param>
        /// <returns>a reference to this object.</returns>
        public Builder Select(int inputId)
        {
            _inputMask |= inputId switch
            {
                > 0 and <= 64 => 1L << (inputId - 1),
                -1 => AllInputsMask,
                _ => throw new ArgumentException("The inputId must be in the range of 1 to 64, or be -1."),
            };
            return this;
        }

        /// <summary>
        /// Build normalized mask, if all inputs were manually selected, inputMask will be normalized to -1.
        ///
        /// <para>PORT NOTE: Java's fails for 64 inputs, and accepts input 64 even if there are fewer
        /// inputs.</para>
        /// </summary>
        /// <exception cref="ArgumentException">If more inputs than that are selected.</exception>
        public InputSelection Build(int inputCount)
        {
            long allSelectedMask = inputCount == 64 ? AllInputsMask : (1L << inputCount) - 1;
            if (_inputMask == allSelectedMask)
            {
                _inputMask = AllInputsMask;
            }
            else if (_inputMask != AllInputsMask && (_inputMask & ~allSelectedMask) != 0)
            {
                throw new ArgumentException(
                    string.Create(
                        CultureInfo.InvariantCulture,
                        $"inputMask [{_inputMask}] selects more than expected number of inputs "
                            + $"[{inputCount}]"));
            }

            return Build();
        }

        public InputSelection Build() => new(_inputMask);
    }
}
