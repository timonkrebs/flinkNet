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

using YamlDotNet.Core;
using YamlDotNet.Core.Events;

namespace FlinkNet.Configuration;

/// <summary>
/// YamlDotNet's parser with the line breaks of YAML 1.2: only line feeds and carriage returns end
/// a line.
///
/// <para>PORT NOTE: YamlDotNet also ends lines at U+0085, U+2028 and U+2029, as YAML 1.1 did. One
/// of them, even in a comment, was enough to make a file unreadable or to change a value. This
/// class hides them from YamlDotNet: it replaces them by characters that do not occur in the text
/// and puts them back into the scalars. SnakeYAML Engine, which Java uses, still takes them for
/// line breaks after a space and then changes the text around them. The port keeps the text as it
/// is written.</para>
/// </summary>
internal sealed class Yaml12Parser : IParser
{
    private const string Yaml11LineBreaks = "\u0085\u2028\u2029";

    private const string BlanksAndYaml11LineBreaks = " \t" + Yaml11LineBreaks;

    // the private-use characters that take the place of Yaml11LineBreaks, in the same order
    private readonly string _standIns;

    private readonly Parser _parser;

    public Yaml12Parser(string text)
    {
        // a character can also be in the text as an escape sequence, \uE000 or \U0000E000, which
        // YamlDotNet decodes
        _standIns = string.Concat(
            Enumerable.Range(0xE000, 0x1900)
                .Where(c => !text.Contains((char)c)
                    && !text.Contains($"{c:X4}", StringComparison.OrdinalIgnoreCase))
                .Take(Yaml11LineBreaks.Length)
                .Select(c => (char)c));
        _parser = new Parser(new StringReader(Replace(text, Yaml11LineBreaks, _standIns)));
    }

    public ParsingEvent? Current { get; private set; }

    public bool MoveNext()
    {
        bool hasNext = _parser.MoveNext();
        Current = _parser.Current is Scalar scalar ? Restore(scalar) : _parser.Current;
        return hasNext;
    }

    private Scalar Restore(Scalar scalar)
    {
        string value = Replace(scalar.Value, _standIns, Yaml11LineBreaks);
        if (scalar.Style == ScalarStyle.Plain)
        {
            // as in Java, they are skipped where a plain scalar starts
            value = value.TrimStart(BlanksAndYaml11LineBreaks.ToCharArray());
        }
        return new Scalar(
            scalar.Anchor,
            scalar.Tag,
            value,
            scalar.Style,
            scalar.IsPlainImplicit,
            scalar.IsQuotedImplicit,
            scalar.Start,
            scalar.End,
            scalar.IsKey);
    }

    private static string Replace(string text, string oldChars, string newChars)
    {
        for (int i = 0; i < oldChars.Length; i++)
        {
            text = text.Replace(oldChars[i], newChars[i]);
        }
        return text;
    }
}
