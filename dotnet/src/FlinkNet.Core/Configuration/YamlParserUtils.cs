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
using System.Text;
using System.Text.RegularExpressions;
using FlinkNet.Util;
using Microsoft.Extensions.Logging;
using YamlDotNet.Core;
using YamlDotNet.RepresentationModel;

namespace FlinkNet.Configuration;

/// <summary>
/// This class contains utility methods to load standard yaml files and convert objects to
/// standard yaml syntax.
///
/// <para>PORT NOTE: Java builds on SnakeYAML Engine. The port parses with YamlDotNet's
/// representation model (so the quoted-vs-plain distinction survives), with the line breaks of
/// YAML 1.2 (<see cref="Yaml12Parser"/>), and applies the YAML 1.2
/// core schema scalar resolution that SnakeYAML's <c>CoreSchema</c> provides; dumping is
/// implemented directly to match SnakeYAML's flow/block output (including its single-quote
/// preference). YamlDotNet error messages do not embed document snippets, so Java's
/// sensitive-data sanitization wrapper is unnecessary.</para>
///
/// <para>Known limitations of YamlDotNet:</para>
/// <list type="bullet">
///   <item><description>A plain key whose last word starts with an asterisk (<c>a *b: v</c>) has
///   to be quoted, because the colon is taken for a part of the key.</description></item>
///   <item><description>An explicit key in a flow collection needs its colon on the same line.
///   Java writes keys of more than 128 characters on two lines.</description></item>
///   <item><description>Double-quoted text and flow collections that continue on the next line
///   have to be indented there, as YAML requires. Java also accepts them without
///   indentation.</description></item>
/// </list>
/// </summary>
public static partial class YamlParserUtils
{
    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(YamlParserUtils));

    // The byte order mark has to be part of the encoding. Otherwise a StreamReader that finds one
    // switches to its own UTF-8, which replaces invalid bytes.
    private static readonly Encoding StrictUtf8 =
        new UTF8Encoding(encoderShouldEmitUTF8Identifier: true, throwOnInvalidBytes: true);

    /// <summary>
    /// Loads the contents of the given YAML file into a map.
    /// </summary>
    /// <param name="file">the YAML file to load.</param>
    /// <returns>a non-null map representing the YAML content. If the file is empty or only
    /// contains comments, an empty map is returned.</returns>
    /// <exception cref="FileNotFoundException">if the YAML file is not found.</exception>
    /// <exception cref="YamlException">if the file cannot be parsed or is not encoded in UTF-8 (or
    /// in UTF-16 or UTF-32 with a byte order mark).</exception>
    /// <exception cref="IOException">if an I/O error occurs while reading from the file.</exception>
    public static IDictionary<string, object?> LoadYamlFile(string file)
    {
        object? root = LoadDocument(file);
        if (root is null)
        {
            return new Dictionary<string, object?>();
        }

        // a non-mapping document is invalid; the cast throws like Java's (Map) cast does
        var map = (System.Collections.IDictionary)root;

        var result = new Dictionary<string, object?>();
        foreach (System.Collections.DictionaryEntry entry in map)
        {
            result[Convert.ToString(entry.Key, CultureInfo.InvariantCulture)!] = entry.Value;
        }
        return result;
    }

    private static object? LoadDocument(string file)
    {
        try
        {
            return LoadSingleDocument(ReadText(file));
        }
        catch (Exception e) when (e is FileNotFoundException or DirectoryNotFoundException)
        {
            Log.LogError(e, "Failed to find YAML file");
            throw;
        }
        catch (YamlException e)
        {
            Log.LogError(e, "Failed to parse YAML configuration");
            throw;
        }
    }

    private static string ReadText(string file)
    {
        try
        {
            return File.ReadAllText(file, StrictUtf8);
        }
        catch (DecoderFallbackException e)
        {
            // replacing the bytes would change a value without anybody noticing
            throw new YamlException($"The YAML file '{file}' is not encoded in UTF-8.", e);
        }
    }

    /// <summary>
    /// Converts the given value to a string representation in the YAML syntax (single-line flow
    /// style).
    ///
    /// <para>Note: This method may perform escaping on certain characters in the value to ensure
    /// proper YAML syntax.</para>
    /// </summary>
    /// <param name="value">The value to be converted.</param>
    /// <returns>The string representation of the value in YAML syntax.</returns>
    public static string ToYamlString(object? value)
    {
        var builder = new StringBuilder();
        EmitFlow(value, builder);
        return builder.ToString();
    }

    /// <summary>
    /// Converts a flat map into a nested map structure and outputs the result as a list of
    /// YAML-formatted strings (block style). Each item in the list represents a single line of
    /// the YAML data.
    /// </summary>
    /// <param name="flattenMap">A map containing flattened keys (e.g., "parent.child.key")
    /// associated with their values.</param>
    /// <returns>A list of strings that represents the YAML data, where each item corresponds to a
    /// line of the data.</returns>
    public static IList<string> ConvertAndDumpYamlFromFlatMap(
        IDictionary<string, object> flattenMap)
    {
        // PORT NOTE: a key that has a value and is also a prefix of another key (a=1, a.b=2)
        // cannot be represented as nested YAML. Java throws a ClassCastException when the value
        // comes first and silently drops the nested keys when it comes second; the port rejects
        // the collision in both orders. Structural nodes are tracked by reference so that map
        // values of the configuration are never mistaken for (and mutated as) nodes.
        var nestedMap = new Dictionary<string, object?>();
        var nodes = new HashSet<object>(ReferenceEqualityComparer.Instance) { nestedMap };
        foreach (KeyValuePair<string, object> entry in flattenMap)
        {
            string[] keys = entry.Key.Split('.');
            Dictionary<string, object?> currentMap = nestedMap;
            for (int i = 0; i < keys.Length - 1; i++)
            {
                if (currentMap.TryGetValue(keys[i], out object? child))
                {
                    if (child is not Dictionary<string, object?> childMap || !nodes.Contains(childMap))
                    {
                        throw PrefixCollision(string.Join('.', keys[..(i + 1)]), entry.Key);
                    }
                    currentMap = childMap;
                }
                else
                {
                    var created = new Dictionary<string, object?>();
                    nodes.Add(created);
                    currentMap[keys[i]] = created;
                    currentMap = created;
                }
            }
            if (currentMap.TryGetValue(keys[^1], out object? existing)
                && existing is not null
                && nodes.Contains(existing))
            {
                throw PrefixCollision(entry.Key, entry.Key + ".*");
            }
            currentMap[keys[^1]] = entry.Value;
        }

        var lines = new List<string>();
        EmitBlockMapping(nestedMap, 0, lines);
        return lines;
    }

    private static ArgumentException PrefixCollision(string valueKey, string nestedKey) =>
        new(
            "The configuration key '" + valueKey + "' has a value and is also a prefix of '"
                + nestedKey + "'; nested YAML cannot represent both without losing an entry.");

    /// <summary>Parses the given YAML string and casts the result to <typeparamref name="T"/>.</summary>
    public static T? ConvertToObject<T>(string value)
    {
        ArgumentNullException.ThrowIfNull(value);
        object? root = LoadSingleDocument(value);
        return root is null ? default : (T?)root;
    }

    // Like snakeyaml-engine's single-document load (Load.loadFromString/InputStream): an empty
    // stream is null, and a second document, even an empty one, is an error rather than
    // silently dropped.
    private static object? LoadSingleDocument(string text)
    {
        var stream = new YamlStream();
        stream.Load(new Yaml12Parser(text));
        if (stream.Documents.Count > 1)
        {
            YamlNode second = stream.Documents[1].RootNode;
            throw new YamlException(
                second.Start, second.End, "expected a single document in the stream");
        }
        return stream.Documents.Count == 0 ? null : NodeToObject(stream.Documents[0].RootNode);
    }

    // --------------------------------------------------------------------------------------------
    //  Parsing: YAML node -> object with YAML 1.2 core schema resolution
    // --------------------------------------------------------------------------------------------

    // PORT NOTE: YamlDotNet resolves an alias to the anchored node itself, so a recursive alias
    // ("a: &a [*a]") would recurse until the stack overflows. snakeyaml-engine builds a
    // self-containing list instead (which Flink's own flattening cannot handle for maps); the
    // port rejects recursive aliases with a YamlException. Aliases that are only shared, not
    // recursive, load as usual: the nodes on the current path are tracked, not all visited ones.
    private static object? NodeToObject(YamlNode node) => NodeToObject(node, null);

    private static object? NodeToObject(YamlNode node, HashSet<YamlNode>? onPath)
    {
        if (node is YamlScalarNode scalar)
        {
            return ScalarToObject(scalar);
        }

        // by reference: YamlNode equality is structural and would recurse on a cycle itself
        onPath ??= new HashSet<YamlNode>(ReferenceEqualityComparer.Instance);
        if (!onPath.Add(node))
        {
            throw new YamlException(node.Start, node.End, "recursive aliases are not supported");
        }
        try
        {
            switch (node)
            {
                case YamlSequenceNode sequence:
                    {
                        var list = new List<object?>();
                        foreach (YamlNode child in sequence.Children)
                        {
                            list.Add(NodeToObject(child, onPath));
                        }
                        return list;
                    }
                case YamlMappingNode mapping:
                    {
                        var map = new Dictionary<object, object?>();
                        foreach (KeyValuePair<YamlNode, YamlNode> child in mapping.Children)
                        {
                            object key = NodeToObject(child.Key, onPath)!;
                            if (!map.TryAdd(key, NodeToObject(child.Value, onPath)))
                            {
                                // matches SnakeYAML's duplicate-key error, without leaking values
                                throw new YamlException("found duplicate key " + key);
                            }
                        }
                        return map;
                    }
                default:
                    throw new YamlException($"Unsupported YAML node type: {node.GetType()}");
            }
        }
        finally
        {
            onPath.Remove(node);
        }
    }

    private static object? ScalarToObject(YamlScalarNode scalar)
    {
        string value = scalar.Value ?? "";

        // the value is not part of the message, since it could be a secret
        YamlException CreateException(string message) => new(scalar.Start, scalar.End, message);

        // explicitly tagged scalars: only the core schema tags and binary are supported
        if (!scalar.Tag.IsEmpty && !scalar.Tag.IsNonSpecific)
        {
            return scalar.Tag.Value switch
            {
                "tag:yaml.org,2002:str" => value,
                "tag:yaml.org,2002:bool" => ResolveBool(value)
                    ?? throw CreateException("Invalid boolean scalar"),
                "tag:yaml.org,2002:int" => ResolveInt(value)
                    ?? throw CreateException("Invalid integer scalar"),
                "tag:yaml.org,2002:float" => ResolveFloat(value)
                    ?? throw CreateException("Invalid float scalar"),
                "tag:yaml.org,2002:null" => null,
                "tag:yaml.org,2002:binary" => ParseBinary(value),
                _ =>
                    throw new YamlException(
                        "could not determine a constructor for the tag " + scalar.Tag.Value),
            };
        }

        // quoted scalars are always strings; plain scalars resolve per the core schema
        return scalar.Style == ScalarStyle.Plain ? ResolveScalar(value) : value;
    }

    // PORT NOTE: Java also accepts Base64 without the padding at its end.
    private static byte[] ParseBinary(string value)
    {
        try
        {
            return Convert.FromBase64String(value);
        }
        catch (FormatException e)
        {
            // without the value, which could be a secret
            throw new YamlException("Invalid binary scalar", e);
        }
    }

    /// <summary>YAML 1.2 core schema resolution for plain scalars.</summary>
    private static object? ResolveScalar(string value)
    {
        switch (value)
        {
            case "":
            case "~":
            case "null":
            case "Null":
            case "NULL":
                return null;
        }

        object? boolValue = ResolveBool(value);
        if (boolValue is not null)
        {
            return boolValue;
        }

        object? intValue = ResolveInt(value);
        if (intValue is not null)
        {
            return intValue;
        }

        object? floatValue = ResolveFloat(value);
        if (floatValue is not null)
        {
            return floatValue;
        }

        return value;
    }

    private static object? ResolveBool(string value) =>
        value switch
        {
            "true" or "True" or "TRUE" => true,
            "false" or "False" or "FALSE" => false,
            _ => null,
        };

    private static object? ResolveInt(string value)
    {
        if (DecimalIntRegex().IsMatch(value))
        {
            // like snakeyaml-engine: int, else long, else an exact BigInteger (never a lossy
            // double through the float fallback)
            return Narrow(BigInteger.Parse(value, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture));
        }
        // hex and octal are unsigned magnitudes (SnakeYAML parses them as positive integers);
        // .NET's hex parsing would reinterpret a set high bit as two's complement
        if (value.StartsWith("0x", StringComparison.Ordinal) && HexIntRegex().IsMatch(value))
        {
            return Narrow(BigInteger.Parse(
                "0" + value[2..], NumberStyles.HexNumber, CultureInfo.InvariantCulture));
        }
        if (value.StartsWith("0o", StringComparison.Ordinal) && OctalIntRegex().IsMatch(value))
        {
            BigInteger octal = BigInteger.Zero;
            foreach (char digit in value.AsSpan(2))
            {
                octal = octal * 8 + (digit - '0');
            }
            return Narrow(octal);
        }
        return null;
    }

    /// <summary>Narrows an integer to int or long where it fits and keeps it as an exact
    /// BigInteger otherwise, as snakeyaml-engine does.</summary>
    private static object Narrow(BigInteger value) =>
        value >= int.MinValue && value <= int.MaxValue ? (object)(int)value
            : value >= long.MinValue && value <= long.MaxValue ? (object)(long)value
            : value;

    private static object? ResolveFloat(string value)
    {
        switch (value)
        {
            case ".inf" or ".Inf" or ".INF" or "+.inf" or "+.Inf" or "+.INF":
                return double.PositiveInfinity;
            case "-.inf" or "-.Inf" or "-.INF":
                return double.NegativeInfinity;
            case ".nan" or ".NaN" or ".NAN":
                return double.NaN;
        }
        if (FloatRegex().IsMatch(value))
        {
            return double.TryParse(value, NumberStyles.Float, CultureInfo.InvariantCulture, out double d)
                ? d
                : null;
        }
        return null;
    }

    [GeneratedRegex("^[-+]?[0-9]+$")]
    private static partial Regex DecimalIntRegex();

    [GeneratedRegex("^0x[0-9a-fA-F]+$")]
    private static partial Regex HexIntRegex();

    [GeneratedRegex("^0o[0-7]+$")]
    private static partial Regex OctalIntRegex();

    [GeneratedRegex(@"^[-+]?(\.[0-9]+|[0-9]+(\.[0-9]*)?)([eE][-+]?[0-9]+)?$")]
    private static partial Regex FloatRegex();

    // --------------------------------------------------------------------------------------------
    //  Dumping
    // --------------------------------------------------------------------------------------------

    private static void EmitFlow(object? value, StringBuilder builder, bool inFlowCollection = false)
    {
        switch (value)
        {
            case null:
                builder.Append("null");
                break;
            case string s:
                builder.Append(FormatScalar(s, inFlowCollection));
                break;
            case bool b:
                builder.Append(b ? "true" : "false");
                break;
            case double d:
                builder.Append(FormatFloatingPoint(d, JavaPrimitives.ToString(d)));
                break;
            case float f:
                builder.Append(FormatFloatingPoint(f, JavaPrimitives.ToString(f)));
                break;
            case TimeSpan duration:
                builder.Append(FormatScalar(TimeUtils.FormatWithHighestUnit(duration), inFlowCollection));
                break;
            case MemorySize memorySize:
                builder.Append(FormatScalar(memorySize.ToString(), inFlowCollection));
                break;
            case Enum e:
                builder.Append(FormatScalar(ConfigurationUtils.GetEnumName(e), inFlowCollection));
                break;
            case byte[] bytes:
                // PORT NOTE: outside of flow collections, Java writes the text as a literal block (|-).
                builder.Append("!!binary \"").Append(Convert.ToBase64String(bytes)).Append('"');
                break;
            case System.Collections.IDictionary rawMap:
                EmitFlowMapEntries(EnumerateEntries(rawMap), builder);
                break;
            case IEnumerable<KeyValuePair<string, string>> stringMap:
                EmitFlowMapEntries(
                    stringMap.Select(e => ((object)e.Key, (object?)e.Value)), builder);
                break;
            case System.Collections.IEnumerable enumerable:
                {
                    builder.Append('[');
                    bool first = true;
                    foreach (object? element in enumerable)
                    {
                        if (!first)
                        {
                            builder.Append(", ");
                        }
                        first = false;
                        EmitFlow(element, builder, inFlowCollection: true);
                    }
                    builder.Append(']');
                    break;
                }
            default:
                builder.Append(Convert.ToString(value, CultureInfo.InvariantCulture));
                break;
        }
    }

    // SnakeYAML's representation of Double/Float: the YAML special values, else Java's toString
    private static string FormatFloatingPoint(double value, string javaString) =>
        double.IsNaN(value) ? ".nan"
            : double.IsPositiveInfinity(value) ? ".inf"
            : double.IsNegativeInfinity(value) ? "-.inf"
            : javaString;

    private static void EmitFlowMapEntries(
        IEnumerable<(object Key, object? Value)> entries, StringBuilder builder)
    {
        builder.Append('{');
        bool first = true;
        foreach ((object key, object? entryValue) in entries)
        {
            if (!first)
            {
                builder.Append(", ");
            }
            first = false;
            EmitFlow(key, builder, inFlowCollection: true);
            builder.Append(": ");
            EmitFlow(entryValue, builder, inFlowCollection: true);
        }
        builder.Append('}');
    }

    private static IEnumerable<(object Key, object? Value)> EnumerateEntries(
        System.Collections.IDictionary map)
    {
        foreach (System.Collections.DictionaryEntry entry in map)
        {
            yield return (entry.Key, entry.Value);
        }
    }

    private static void EmitBlockMapping(
        Dictionary<string, object?> map, int indent, List<string> lines)
    {
        string padding = new(' ', indent);
        foreach (KeyValuePair<string, object?> entry in map)
        {
            string key = FormatScalar(entry.Key);
            object? value = entry.Value;
            if (TryAsNestedMap(value, out Dictionary<string, object?>? nested))
            {
                // an empty block mapping has no representation; a bare "key:" reloads as null
                if (nested.Count == 0)
                {
                    lines.Add(padding + key + ": {}");
                    continue;
                }
                lines.Add(padding + key + ":");
                EmitBlockMapping(nested, indent + 2, lines);
            }
            else if (value is System.Collections.IEnumerable sequence and not (string or byte[]))
            {
                var elements = sequence.Cast<object?>().ToList();
                // an empty block sequence has no representation; a bare "key:" reloads as null
                if (elements.Count == 0)
                {
                    lines.Add(padding + key + ": []");
                    continue;
                }
                lines.Add(padding + key + ":");
                foreach (object? element in elements)
                {
                    // SnakeYAML's block style puts the dash at the key's indentation
                    if (TryAsNestedMap(element, out Dictionary<string, object?>? elementMap))
                    {
                        // an empty map item has no block lines to share the dash with
                        if (elementMap.Count == 0)
                        {
                            lines.Add(padding + "- {}");
                            continue;
                        }
                        var sub = new List<string>();
                        EmitBlockMapping(elementMap, indent + 2, sub);
                        // the first entry of a map item shares the dash line; the dash plus
                        // space exactly replaces the two indent spaces, keeping alignment
                        sub[0] = padding + "- " + sub[0][(indent + 2)..];
                        lines.AddRange(sub);
                    }
                    else
                    {
                        lines.Add(padding + "- " + ToYamlString(element));
                    }
                }
            }
            else
            {
                lines.Add(padding + key + ": " + ToYamlString(value));
            }
        }
    }

    private static bool TryAsNestedMap(
        object? value, [System.Diagnostics.CodeAnalysis.NotNullWhen(true)] out Dictionary<string, object?>? nested)
    {
        switch (value)
        {
            case Dictionary<string, object?> direct:
                nested = direct;
                return true;
            case string:
                nested = null;
                return false;
            case System.Collections.IDictionary raw:
                nested = new Dictionary<string, object?>();
                foreach (System.Collections.DictionaryEntry entry in raw)
                {
                    nested[Convert.ToString(entry.Key, CultureInfo.InvariantCulture)!] = entry.Value;
                }
                return true;
            case IEnumerable<KeyValuePair<string, string>> stringMap:
                nested = new Dictionary<string, object?>();
                foreach (KeyValuePair<string, string> entry in stringMap)
                {
                    nested[entry.Key] = entry.Value;
                }
                return true;
            default:
                nested = null;
                return false;
        }
    }

    /// <summary>
    /// Writes the string plain if YAML reads it back as the same string, else in single quotes, or
    /// in double quotes if it contains characters that have to be escaped. These are the rules of
    /// SnakeYAML's emitter, so the text is the same as Java's.
    ///
    /// <para>PORT NOTE: outside of flow collections Java writes a string with line breaks as a
    /// literal block (<c>|</c>). <c>toYAMLString</c> then cuts off the last line break, even if it
    /// belongs to the string. The port uses double quotes there as well.</para>
    /// </summary>
    private static string FormatScalar(string value, bool inFlowCollection = false) =>
        value.Any(NeedsEscape) ? DoubleQuote(value)
            : NeedsQuotes(value, inFlowCollection) ? "'" + value.Replace("'", "''") + "'"
            : value;

    private static bool NeedsQuotes(string value, bool inFlowCollection)
    {
        // plain text that stands for a number, a boolean or null would not stay a string
        if (value.Length == 0 || ResolveScalar(value) is not string)
        {
            return true;
        }
        if (value[0] == ' ' || value[^1] == ' ')
        {
            return true;
        }
        // document markers
        if (value.StartsWith("---", StringComparison.Ordinal)
            || value.StartsWith("...", StringComparison.Ordinal))
        {
            return true;
        }
        if ("#,[]{}&*!|>'\"%@`".Contains(value[0]))
        {
            return true;
        }
        // these start a sequence item, a key or a value only if a space follows: "- a", but not "-a"
        if (value[0] is '-' or '?' or ':' && (value.Length == 1 || value[1] == ' '))
        {
            return true;
        }
        if (inFlowCollection && value.IndexOfAny([',', '?', '[', ']', '{', '}', ':']) >= 0)
        {
            return true;
        }
        return value.Contains(": ") || value.EndsWith(':') || value.Contains(" #");
    }

    // everything that YAML does not consider printable, and its line breaks
    private static bool NeedsEscape(char c) =>
        c is < ' ' or (> '~' and < '\u00A0') or '\u2028' or '\u2029' or '\uFFFE' or '\uFFFF';

    private static string DoubleQuote(string value)
    {
        var builder = new StringBuilder("\"");
        foreach (char c in value)
        {
            string? escape = c switch
            {
                '"' => "\\\"",
                '\\' => "\\\\",
                '\0' => "\\0",
                '\a' => "\\a",
                '\b' => "\\b",
                '\t' => "\\t",
                '\n' => "\\n",
                '\v' => "\\v",
                '\f' => "\\f",
                '\r' => "\\r",
                '\u001B' => "\\e",
                '\u0085' => "\\N",
                '\u00A0' => "\\_",
                '\u2028' => "\\L",
                '\u2029' => "\\P",
                _ when !NeedsEscape(c) => null,
                <= '\u00FF' => "\\x" + ((int)c).ToString("x2", CultureInfo.InvariantCulture),
                _ => "\\u" + ((int)c).ToString("x4", CultureInfo.InvariantCulture),
            };
            builder.Append(escape ?? c.ToString());
        }
        return builder.Append('"').ToString();
    }
}
