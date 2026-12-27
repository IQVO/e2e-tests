#!/usr/bin/env python3
"""check-required-env.py -- the harness-env sensor of this repo.

Fails when a service the harness starts declares a required environment
variable that the harness never sets. The weekly `E2E Behaviour` run of
2026-11-30 died at boot twice this way (`HELD_STOCK_EXCEPTIONS_CONSUMER_GROUP`,
`PROCESS_FLOW_CONSUMER_GROUP`): a service had made a consumer-group variable
mandatory and nothing in this repo noticed until the scheduled run.

How it works -- nothing below is a hand-typed copy of the estate:

1. The registry. Every `start_service` / `start_service_in` block of
   scripts/services.sh (the one definition of each service's environment) plus
   the MCP / ops-agent blocks inlined in scripts/03-up-services.sh names a
   binary and its KEY=VALUE environment. scripts/01-build.sh maps that binary
   to `${X_REPO}/cmd/<pkg>` and env.sh resolves X_REPO. The values are expanded
   against env.sh itself (sourced by bash with `set -a`), so the sensor sees
   exactly the environment the harness passes: an env.sh variable that does
   not exist expands to nothing, exactly as the service would see it.
2. The declaration. The service's Go sources -- cmd/<pkg> and the config-ish
   internal packages, comments stripped -- are read for the boot-error sites
   that name a variable:
       errors.New("X is required: ...")            fmt.Errorf("%s is required: ...", X)
       X + " is required: ..."                      "X=kafka requires Y" / "%s=kafka requires %s"
       fmt.Errorf("%w: set %s", ..., strings.Join(missing, ...))
       {"X_MODE", "X_CONSUMER_GROUP", ...}          (a mode+group pair: the group is mandatory)
   and the names feeding them are resolved: string literals, package consts
   (also `pkg.Const`, through the file's imports), a range over a `[]string` /
   `[]struct{...}` literal (keyed or positional), a `strings.Join` of a slice
   the loop appends to, and a local helper's parameter followed to its callers.
   A site the resolver cannot read is reported as a failure, never skipped: a
   new declaration shape must extend this file, not slip past it.
3. Conditional declarations (`X_MODE=kafka requires X_CONSUMER_GROUP`,
   `X is required when Y is set`, `X is required when Y_MODE=http`,
   `X=live requires ...`) count only when the
   harness turns the condition on for that service.

Usage (stdlib only):
    python3 scripts/check-required-env.py                      # siblings' working trees
    python3 scripts/check-required-env.py --ref origin/develop # the refs the weekly run checks out
    python3 scripts/check-required-env.py --list-repos         # repos the registry needs (for a CI checkout)
Exit status 1 on any gap or unreadable declaration site.
"""
import argparse
import io
import re
import subprocess
import sys
import tarfile
from pathlib import Path

HARNESS_ROOT = Path(__file__).resolve().parents[1]
ENV_NAME = re.compile(r"^[A-Z][A-Z0-9_]+$")
VERB = re.compile(r"%(?:\[(\d+)\])?[-+ #0]*[.\d]*([a-zA-Z])")
TOKENS = re.compile(r'//[^\n]*|/\*.*?\*/|"(?:[^"\\\n]|\\.)*"|`[^`]*`|\'(?:[^\'\\\n]|\\.)*\'', re.S)
IMPORT = re.compile(r'^[ \t]*(?:import[ \t]+)?(?:(\w+)[ \t]+)?"([^"]+)"[ \t]*$', re.M)
CONST_DECL = re.compile(r'^[ \t]*(?:(?:const|var)[ \t]+)?([A-Za-z_]\w*)[ \t]*(?:string[ \t]*)?=[ \t]*("(?:[^"\\]|\\.)*"|`[^`]*`)[ \t]*$')
# The packages under internal/ whose boot errors are read besides cmd/<pkg>
# (dock-scheduling's groups and slotting-optimization's runtime live there).
CONFIGISH = re.compile(r"^(config|runtime|groups|bootconfig|composition|env|boot)[a-z_]*\.go$")

# Variables a service requires only behind a flag the harness leaves off, where
# the flag is a plain `if !enabled { return }` no source reader can see. Each
# entry names that flag: the variable counts as conditional on it, so a harness
# that ever turns the flag on is still checked.
CONDITIONAL_BY_CODE = {
    ("returns-processing", "cmd/api", "NETWORK_RETURNS_BASE_URL"): "NETWORK_RETURNS_POLLER_ENABLED",
    ("returns-processing", "cmd/api", "NETWORK_RETURNS_VENDOR_ID"): "NETWORK_RETURNS_POLLER_ENABLED",
}


# --------------------------------------------------------------------------
# Go text helpers
# --------------------------------------------------------------------------

def strip_comments(text):
    """Blank out // and /* */ comments 1:1 (strings kept, offsets and lines kept)."""
    def blank(m):
        tok = m.group(0)
        return "".join(c if c == "\n" else " " for c in tok) if tok.startswith("/") else tok
    return TOKENS.sub(blank, text)


def line_of(text, pos):
    return text.count("\n", 0, pos) + 1


def matching(text, open_pos):
    """Index just past the bracket/brace/paren closing text[open_pos]."""
    pairs, depth, i = {"(": ")", "[": "]", "{": "}"}, 0, open_pos
    while i < len(text):
        c = text[i]
        if c in '"`':
            i += 1
            while i < len(text) and text[i] != c:
                i += 2 if c != '`' and text[i] == "\\" else 1
        elif c == text[open_pos]:
            depth += 1
        elif c == pairs[text[open_pos]]:
            depth -= 1
            if depth == 0:
                return i + 1
        i += 1
    return len(text)


def split_top(s, sep=","):
    """Split s on sep outside brackets, braces, parens and string literals."""
    parts, depth, start, i = [], 0, 0, 0
    while i < len(s):
        c = s[i]
        if c in '"`':
            i += 1
            while i < len(s) and s[i] != c:
                i += 2 if c != '`' and s[i] == "\\" else 1
        elif c in "([{":
            depth += 1
        elif c in ")]}":
            depth -= 1
        elif c == sep and depth == 0:
            parts.append(s[start:i])
            start = i + 1
        i += 1
    parts.append(s[start:])
    return [p.strip() for p in parts]


def unquote(lit):
    """Go string literal -> its text (the escapes that occur here are plain)."""
    lit = lit.strip()
    if len(lit) >= 2 and lit[0] == lit[-1] and lit[0] in '"`':
        return lit[1:-1]
    return None


def call_args(text, open_pos):
    """Top-level arguments of the call whose '(' is at open_pos."""
    return split_top(text[open_pos + 1 : matching(text, open_pos) - 1])


def literal(expr):
    """The text of a Go string literal expression, or None."""
    return unquote(expr.strip())


# --------------------------------------------------------------------------
# Consts: name -> {value: {package directories declaring it}}
# --------------------------------------------------------------------------

def const_table(files):
    table = {}
    for path, text in files.items():
        for line in text.split("\n"):
            m = CONST_DECL.match(line)
            if m:
                table.setdefault(m.group(1), {}).setdefault(unquote(m.group(2)), set()).add(str(Path(path).parent))
    return table


def lookup_const(table, name, dirs):
    """The one value of `name` among the given package directories (or anywhere, if ambiguous)."""
    values = [v for v, where in table.get(name, {}).items() if where & set(dirs)] or list(table.get(name, {}))
    return values[0] if len(values) == 1 else None


def package_dir(text, alias, here, dirs):
    """Directory of the package imported as `alias` by text (same package when it is not an import)."""
    for m in IMPORT.finditer(text):
        path = m.group(2)
        if (m.group(1) or path.rsplit("/", 1)[-1]) == alias:
            found = [d for d in dirs if path.endswith("/" + d)]
            return found[0] if found else here
    return here


def string_expr(expr, table, text, here, dirs):
    """Evaluate a Go string expression: literal, const, pkg.Const, `+` chain."""
    values = []
    for part in split_top(expr, "+"):
        part = part.strip()
        while part.startswith("(") and part.endswith(")"):
            part = part[1:-1].strip()
        lit = literal(part)
        if lit is None:
            sel = re.fullmatch(r"(\w+)\.([A-Za-z_]\w*)", part)
            name = sel.group(2) if sel else part if re.fullmatch(r"[A-Za-z_]\w*", part) else None
            if name is None:
                return None
            where = [package_dir(text, sel.group(1), here, dirs)] if sel else [here]
            lit = lookup_const(table, name, where)
            if lit is None:
                return None
        values.append(lit)
    return "".join(values)


# --------------------------------------------------------------------------
# Expression -> variable names
# --------------------------------------------------------------------------

class Unresolved(ValueError):
    """The expression feeding an error site cannot be read (message says why)."""

    def __init__(self, message, blind_spot=False):
        super().__init__(message)
        self.blind_spot = blind_spot


def enclosing_func(text, pos):
    """(name, start) of the func declaration containing pos, if any."""
    starts = [m for m in re.finditer(r"\bfunc\s+(\w+)\s*\(", text) if m.start() < pos]
    return (starts[-1].group(1), starts[-1].start()) if starts else (None, 0)


def range_source(text, var, pos):
    """Position of the expression `var` ranges over in the loop enclosing pos."""
    _, start = enclosing_func(text, pos)
    loops = [m for m in re.finditer(r"\bfor\s+(?:\w+\s*,\s*)?%s\s*(?::=|=)\s*range\s+" % var, text[start:pos])]
    return start + loops[-1].end() if loops else None


def composite_elements(text, pos):
    """(`struct{...}` type body or '', [element, ...]) of the `[]T{...}` at pos."""
    if pos >= len(text) or text[pos] != "[":
        return None
    after = matching(text, pos)
    rest, type_body = text[after:].lstrip(), ""
    if rest.startswith("struct"):
        brace = text.index("{", after)
        type_body, rest = text[brace:matching(text, brace)], text[matching(text, brace):].lstrip()
    rest = rest.lstrip("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_.")  # the element type (string, pkg.T)
    if not rest.startswith("{"):
        return None
    after = len(text) - len(rest)
    return type_body, split_top(text[after + 1 : matching(text, after) - 1])


def struct_fields(type_body):
    """Ordered field names of a `struct{...}` type body (`env, what string; dst *string` -> env, what, dst)."""
    names = []
    for field in split_top(type_body.strip()[1:-1], ";"):
        tokens = field.strip().split()
        if len(tokens) > 1:
            names.extend(t.strip(",") for t in tokens[:-1] if t.strip(","))
    return names


def package_value(text, name):
    """Text after a package-level `name = ` / `var name = `, or None."""
    found = None
    for m in re.finditer(r"^[ \t]*(?:var[ \t]+)?%s[ \t]*=[ \t]*" % re.escape(name), text, re.M):
        found = m
    return text[found.end():] if found else None


def composite_at(text, src, var):
    """The composite literal `var` ranges over, inline or from a package-level var."""
    if src is None:
        raise Unresolved("%s is neither a const nor a range variable" % var)
    comp = composite_elements(text, src)
    if comp is None:
        ranged = text[src:].split()[0]
        rhs = package_value(text, ranged)
        if rhs is None:
            raise Unresolved("range over a parameter (%s), not a literal" % ranged, blind_spot=True)
        comp = composite_elements(rhs, 0)
        if comp is None:
            raise Unresolved("range over %s, whose value is not a composite literal" % ranged)
    return comp


def resolve_expr(expr, text, pos, table, here, dirs):
    """Resolve one Go expression to the list of variable names it denotes."""
    expr = expr.strip()
    lit = literal(expr)
    if lit is not None:
        return [lit] if ENV_NAME.match(lit) else []
    sel = re.fullmatch(r"(\w+)\.([A-Za-z_]\w*)", expr)
    if sel:
        if range_source(text, sel.group(1), pos) is None:
            value = lookup_const(table, sel.group(2), [package_dir(text, sel.group(1), here, dirs)])
            if value is None:
                raise Unresolved("%s is not a package string const" % expr)
            return [value]
        comp = composite_at(text, range_source(text, sel.group(1), pos), sel.group(1))
        fields, names = struct_fields(comp[0]), []
        for element in comp[1]:
            if not element.startswith("{"):
                continue
            for i, item in enumerate(split_top(element[1:-1])):
                key, _, value = item.partition(":")
                if key.strip() == sel.group(2):  # keyed: {env: X, ...}
                    names.extend(resolve_expr(value, text, pos, table, here, dirs))
                elif i < len(fields) and fields[i] == sel.group(2):  # positional: {X, ...}
                    names.extend(resolve_expr(item, text, pos, table, here, dirs))
        return names
    if re.fullmatch(r"[A-Za-z_]\w*", expr):
        # A range variable shadows any const of the same name: `for _, name := range envs` must not read a
        # `name = "x"` assignment that another file's function happens to contain.
        value = None if range_source(text, expr, pos) is not None else lookup_const(table, expr, [here])
        if value is not None:
            return [value]
        names = []
        for element in composite_at(text, range_source(text, expr, pos), expr)[1]:
            if element:
                names.extend(resolve_expr(element, text, pos, table, here, dirs))
        return names
    joined = re.fullmatch(r"strings\.Join\(\s*([A-Za-z_]\w*)\s*,.*\)", expr, re.S)
    if joined:
        _, start = enclosing_func(text, pos)
        body, names = text[start:pos], []
        for app in re.finditer(r"append\(\s*%s\s*,\s*" % re.escape(joined.group(1)), body):
            appended = call_args(body, body.index("(", app.start()))[1:]  # the values, after the slice itself
            names.extend(name for value in appended for name in resolve_expr(value, text, start + app.end(), table, here, dirs))
        if not names:
            raise Unresolved("slice %s is never appended to before the error" % joined.group(1))
        return names
    raise Unresolved("unsupported expression %r" % expr[:60])


# --------------------------------------------------------------------------
# Declaration sites
# --------------------------------------------------------------------------

class Declaration:
    """One boot-error site: the variables it makes mandatory, under what condition."""

    def __init__(self, names, condition, where, expected=None):
        self.names, self.condition, self.where, self.expected = names, condition, where, expected


def verb_map(fmt):
    """[(position in fmt, index into args)] of every verb of the format string."""
    out, auto = [], 0
    for m in VERB.finditer(fmt):
        if m.group(2) != "%":
            idx = int(m.group(1)) - 1 if m.group(1) else auto
            out.append((m.start(), idx))
            auto = idx + 1
    return out


def verb_arg(fmt, pos, args):
    """(index, expression) of the first verb at or after pos."""
    for start, idx in verb_map(fmt):
        if start >= pos:
            if idx >= len(args):
                raise Unresolved("format has fewer arguments than verbs")
            return idx, args[idx]
    raise Unresolved("no verb at position %d of the format" % pos)


def condition_var(token, at, fmt, args, text, pos, table, ctx):
    if token.startswith("%"):
        names = resolve_expr(verb_arg(fmt, at, args)[1], text, pos, table, *ctx)
        if not names:
            raise Unresolved("condition verb carries no variable name")
        return names[0]
    return token


def condition_of(prefix, fmt, args, text, pos, table, ctx):
    """The gate in the text before `requires`: `X=kafka ` -> value, `X ` -> set."""
    m = re.search(r"([A-Z][A-Z0-9_]*|%[sdvq])\s*=\s*([a-z]+|%[sdvq])\s*$", prefix)
    if m:
        var = condition_var(m.group(1), m.start(1), fmt, args, text, pos, table, ctx)
        try:
            return ("value", var, condition_var(m.group(2), m.start(2), fmt, args, text, pos, table, ctx))
        except Unresolved:
            return ("set", var)
    m = re.search(r"([A-Z][A-Z0-9_]*|%[sdvq])\s+$", prefix)
    return ("set", condition_var(m.group(1), m.start(1), fmt, args, text, pos, table, ctx)) if m else None


def analyse_format(fmt, args, text, pos, table, where, ctx):
    """Declarations of one fmt.Errorf / fmt.Sprintf format string (ctx = (here, dirs))."""
    found, resolve = [], lambda at: resolve_expr(verb_arg(fmt, at, args)[1], text, pos, table, *ctx)  # noqa: E731
    for m in re.finditer(r"%[sdvq] is required when %[sdvq] is set", fmt):
        cond = resolve(m.start() + len("%s is required when "))
        found.append(Declaration(resolve(m.start()), ("set", cond[0] if cond else None), where))
    for m in re.finditer(r"%[sdvq] is required when (%[sdvq]|[A-Z][A-Z0-9_]+)=(%[sdvq]|[a-z]+)", fmt):
        var = condition_var(m.group(1), m.start(1), fmt, args, text, pos, table, ctx)
        value = condition_var(m.group(2), m.start(2), fmt, args, text, pos, table, ctx)
        found.append(Declaration(resolve(m.start()), ("value", var, value), where))
    for m in re.finditer(r"%[sdvq] is required\b(?! when)", fmt):
        found.append(Declaration(resolve(m.start()), None, where))
    for m in re.finditer(r"requires\s+(%[sdvq]|[A-Z][A-Z0-9_]+)(=[a-z]+)?", fmt):
        token = m.group(1)
        names = [token] if not token.startswith("%") else resolve(m.start(1))
        cond = condition_of(fmt[:m.start()], fmt, args, text, pos, table, ctx)
        if m.group(2):  # `requires Y=kafka`: Y must carry that value once the gate is on
            found.append(Declaration([n for n in names if ENV_NAME.match(n)], cond, where, expected=m.group(2)[1:]))
        else:
            found.append(Declaration(names, cond, where))
    for m in re.finditer(r"(?:^|:\s*)set\s+(%[sdvq])", fmt):  # dock-scheduling: "%w: set %s" of a joined slice of missing variables
        _, expr = verb_arg(fmt, m.start(1), args)
        if expr.lstrip().startswith("strings.Join("):
            found.append(Declaration(resolve_expr(expr, text, pos, table, *ctx), None, where))
    return [d for d in found if d.names]


def analyse_errors_new(arg, text, pos, table, where, ctx):
    """Declarations of one `errors.New(...)`: a literal, a const chain or fmt.Sprintf."""
    if arg.lstrip().startswith("fmt.Sprintf("):
        inner = arg.lstrip()[len("fmt.Sprintf("):]
        fmt = string_expr(split_top(inner)[0], table, text, *ctx)
        if fmt is None:
            raise Unresolved("fmt.Sprintf format is not a literal")
        return analyse_format(fmt, split_top(inner)[1:], text, pos, table, where, ctx)
    message = string_expr(arg, table, text, *ctx)
    if message is None:
        parts = split_top(arg, "+")
        if len(parts) == 2 and " is required" in parts[1]:
            return [Declaration(resolve_expr(parts[0], text, pos, table, *ctx), None, where)]
        return []
    found = []
    for m in re.finditer(r"([A-Z][A-Z0-9_]*) is required when ([A-Z][A-Z0-9_]*)=([a-z]+)\b", message):
        found.append(Declaration([m.group(1)], ("value", m.group(2), m.group(3)), where))
    for m in re.finditer(r"([A-Z][A-Z0-9_]*) is required when ([A-Z][A-Z0-9_]*) is set\b", message):
        found.append(Declaration([m.group(1)], ("set", m.group(2)), where))
    for m in re.finditer(r"([A-Z][A-Z0-9_]*) is required\b(?! when)", message):
        found.append(Declaration([m.group(1)], None, where))
    for m in re.finditer(r"([A-Z][A-Z0-9_]*)=([a-z]+) requires ([A-Z][A-Z0-9_]+)", message):
        found.append(Declaration([m.group(3)], ("value", m.group(1), m.group(2)), where))
    return found


def mode_group_pairs(text, path):
    """`{"X_MODE", "X_CONSUMER_GROUP", ...}` literals: the group is mandatory."""
    found = []
    for m in re.finditer(r'\{\s*"[A-Z][A-Z0-9_]*_MODE"\s*,\s*"([A-Z][A-Z0-9_]*_CONSUMER_GROUP)"|GroupEnv:\s*"([A-Z][A-Z0-9_]*_CONSUMER_GROUP)"', text):
        found.append(Declaration([m.group(1) or m.group(2)], None, "%s:%d" % (path, line_of(text, m.start()))))
    return found


def analyse_file(path, text, table, dirs):
    """Declarations of one scanned Go file (text already comment-stripped)."""
    found, ctx = [], (str(Path(path).parent), dirs)
    for m in re.finditer(r"\b(?:errors\.New|fmt\.Errorf|fmt\.Sprintf)\s*\(", text):
        where = "%s:%d" % (path, line_of(text, m.start()))
        try:
            args = call_args(text, m.end() - 1)
            if m.group(0).startswith("errors.New"):
                found.extend(analyse_errors_new(args[0], text, m.start(), table, where, ctx))
                continue
            fmt = string_expr(args[0], table, text, *ctx)
            if fmt is None or not re.search(r"required|requires|\bset %", fmt):
                continue
            found.extend(analyse_format(fmt, args[1:], text, m.start(), table, where, ctx))
        except Unresolved as err:
            found.append(Declaration([], ("unresolved", str(err), err.blind_spot), where))
    if Path(path).parts[0] == "cmd":
        found.extend(mode_group_pairs(text, path))
    return found


def scanned_files(files, cmd_pkg):
    """{path: text} of the files read for one binary: cmd/<pkg> and config-ish internal packages."""
    return {path: text for path, text in files.items()
            if (Path(path).parts[0] == "cmd" and len(Path(path).parts) > 1 and Path(path).parts[1] == cmd_pkg)
            or (Path(path).parts[0] == "internal" and CONFIGISH.match(Path(path).parts[-1]))}


def analyse_service(files, cmd_pkg):
    """Declarations of one binary, with the sites the reader could not follow."""
    table, scanned = const_table(files), scanned_files(files, cmd_pkg)
    dirs = {str(Path(p).parent) for p in files}
    decls = []
    for path, text in scanned.items():
        decls.extend(analyse_file(path, text, table, dirs))
    return follow_parameters(decls, scanned, table)


def follow_parameters(decls, scanned, table):
    """Resolve `fmt.Errorf("%s is required", name)` inside a helper whose `name`
    parameter every caller passes as a literal (returns-processing's errRequiredEnv)."""
    out = []
    for decl in decls:
        cond = decl.condition
        if not (cond and cond[0] == "unresolved" and "neither a const nor a range variable" in cond[1]):
            out.append(decl)
            continue
        name = re.search(r"(\w+) is neither", cond[1]).group(1)
        text = scanned[decl.where.rsplit(":", 1)[0]]
        func, _ = enclosing_func(text, _offset(text, decl.where))
        index = _parameter_index(text, func, name)
        callers = [call_args(other, m.end() - 1) for other in scanned.values()
                   for m in re.finditer(r"(?<!func )\b%s\(" % re.escape(func or "_"), other)]
        names = [literal(c[index]) for c in callers if index is not None and index < len(c)]
        if names and all(names) and all(ENV_NAME.match(n) for n in names):
            out.append(Declaration(sorted(set(names)), None, decl.where))
        else:
            out.append(decl)
    return out


def _parameter_index(text, func, name):
    m = re.search(r"\bfunc\s+%s\s*\(([^)]*)\)" % re.escape(func or "_"), text)
    if not m:
        return None
    names = []
    for param in split_top(m.group(1)):
        names.extend(n.strip() for n in re.split(r"\s", param, maxsplit=1)[0].split(","))
    return names.index(name) if name in names else None


def _offset(text, where):
    line = int(where.rsplit(":", 1)[1])
    return sum(len(part) + 1 for part in text.split("\n")[: line - 1])


# --------------------------------------------------------------------------
# The harness registry
# --------------------------------------------------------------------------

def harness_env(harness_root):
    """env.sh sourced by bash with `set -a`: {NAME: value}."""
    script = 'set -a; source "./env.sh" >/dev/null 2>&1; env -0'
    out = subprocess.run(["bash", "-c", script], cwd=str(harness_root), capture_output=True, check=True).stdout
    env = {}
    for entry in out.split(b"\0"):
        if b"=" in entry:
            key, value = entry.split(b"=", 1)
            env[key.decode()] = value.decode()
    return env


START = re.compile(
    r'^[ \t]*start_service(?:_in)?[ \t]+'
    r'(?:"\$\{BIN_DIR\}/(?P<bin0>\S+?)"'
    r'|\S+[ \t]+"?\$\{BIN_DIR\}/(?P<bin1>\S+?)"?'
    r'|\S+[ \t]+\S+[ \t]+"?\$\{BIN_DIR\}/(?P<bin2>\S+?)"?)[ \t]*\\[ \t]*$')


def start_blocks(shell_text):
    """[(binary, {KEY: raw value})] of every start_service / start_service_in block."""
    blocks, lines, i = [], shell_text.split("\n"), 0
    while i < len(lines):
        m = START.match(lines[i])
        i += 1
        if not m:
            continue
        env = {}
        while i < len(lines):
            line = lines[i].rstrip()
            more = line.endswith("\\")
            kv = re.match(r"^([A-Z][A-Z0-9_]*)=(.*)$", (line[:-1] if more else line).strip())
            if kv:
                env[kv.group(1)] = kv.group(2).strip()
            i += 1
            if not more:
                break
        blocks.append((m.group("bin0") or m.group("bin1") or m.group("bin2"), env))
    return blocks


def build_map(build_text):
    """binary -> (repo variable, cmd package) from scripts/01-build.sh's build_one lines."""
    return {m.group(1): (m.group(2), m.group(3)) for m in re.finditer(
        r'^[ \t]*build_one[ \t]+(\S+)[ \t]+"\$\{(\w+)\}"[ \t]+([\w-]+)[ \t]*$', build_text, re.M)}


def expand(raw, env):
    """A start_service value with its `${VAR}` expanded against env.sh ('' when
    undefined) and its surrounding quotes removed, as `env KEY=VALUE` would pass it."""
    value = re.sub(r"\$\{(\w+)(?::-[^}]*)?\}", lambda m: env.get(m.group(1), ""), raw.strip())
    return value[1:-1] if len(value) >= 2 and value[0] == value[-1] == '"' else value


def harness_services(harness_root):
    """[(binary, repo dir, cmd pkg, {KEY: expanded value})] from the harness's own files."""
    env = harness_env(harness_root)
    blocks = start_blocks((harness_root / "scripts/services.sh").read_text())
    blocks += start_blocks((harness_root / "scripts/03-up-services.sh").read_text())
    builds = build_map((harness_root / "scripts/01-build.sh").read_text())
    services = []
    for binary, raw_env in blocks:
        if binary not in builds:
            raise SystemExit("check-required-env: %s is started but not built by scripts/01-build.sh" % binary)
        repo_var, cmd_pkg = builds[binary]
        if not env.get(repo_var):
            raise SystemExit("check-required-env: env.sh does not define %s (needed by %s)" % (repo_var, binary))
        services.append((binary, Path(env[repo_var]), cmd_pkg, {k: expand(v, env) for k, v in raw_env.items()}))
    return services


# --------------------------------------------------------------------------
# Reading a service
# --------------------------------------------------------------------------

def service_sources(repo, ref):
    """{relpath: text} of the non-test Go files under cmd/ and internal/."""
    files = {}
    if ref:
        proc = subprocess.run(["git", "-C", str(repo), "archive", "--format=tar", ref, "cmd", "internal"], capture_output=True)
        if proc.returncode != 0:
            raise SystemExit("check-required-env: %s has no ref %s (%s)" % (repo.name, ref, proc.stderr.decode().strip()))
        with tarfile.open(fileobj=io.BytesIO(proc.stdout)) as tar:
            for member in tar.getmembers():
                if member.isfile() and member.name.endswith(".go"):
                    files[member.name] = tar.extractfile(member).read().decode()
    else:
        for sub in ("cmd", "internal"):
            if (repo / sub).is_dir():
                for path in sorted((repo / sub).rglob("*.go")):
                    files[str(path.relative_to(repo))] = path.read_text()
    for name in [n for n in files if n.endswith("_test.go") or "testdata" in Path(n).parts]:
        del files[name]
    return files


def stripped(sources):
    return {name: strip_comments(text) for name, text in sources.items()}


# --------------------------------------------------------------------------
# The audit
# --------------------------------------------------------------------------

def condition_holds(cond, env):
    return bool(env.get(cond[1])) if cond[0] == "set" else env.get(cond[1]) == cond[2]


def describe(cond):
    return "%s set" % cond[1] if cond[0] == "set" else "%s=%s" % (cond[1], cond[2])


def classify(decls, binary, repo, cmd_pkg, env):
    """Split one binary's declarations into (gaps, checked, notes, unreadable)."""
    gaps, checked, notes, unreadable = [], set(), [], []
    for decl in decls:
        for (r, c, name), flag in CONDITIONAL_BY_CODE.items():
            if (r, c) == (repo, "cmd/" + cmd_pkg) and name in decl.names and decl.condition is None:
                decl.condition = ("set", flag)
        cond = decl.condition
        if cond and cond[0] == "unresolved":
            (notes if cond[2] else unreadable).append("  %s %s: %s: %s" % ("note " if cond[2] else "UNREADABLE", binary, decl.where, cond[1]))
            continue
        if cond and not cond[1]:
            unreadable.append("  UNREADABLE %s: %s: the condition names no variable" % (binary, decl.where))
            continue
        if cond and not condition_holds(cond, env):
            notes.append("  off   %s: %s only with %s (%s)" % (binary, ", ".join(decl.names), describe(cond), decl.where))
            continue
        for name in decl.names:
            wanted = decl.expected and env.get(name)
            if not env.get(name) or wanted:
                gaps.append("  GAP   %s (%s cmd/%s): %s is required (%s) but the harness never sets it%s" % (
                    binary, repo, cmd_pkg, name, decl.where, " to %s" % decl.expected if wanted else ""))
            else:
                checked.add(name)
    return gaps, checked, notes, unreadable


def audit(harness_root, ref=None, out=sys.stdout):
    services = harness_services(harness_root)
    gaps, notes, unreadable = [], [], []
    print("required-env: %d binaries from scripts/services.sh + scripts/03-up-services.sh; services read from %s" % (
        len(services), ref or "the working tree"), file=out)
    for binary, repo, cmd_pkg, env in services:
        if not repo.is_dir():
            raise SystemExit("check-required-env: %s is not checked out at %s (REPOS_ROOT)" % (repo.name, repo))
        files = stripped(service_sources(repo, ref))
        found, checked, noted, unknown = classify(analyse_service(files, cmd_pkg), binary, repo.name, cmd_pkg, env)
        gaps, notes, unreadable = gaps + found, notes + noted, unreadable + unknown
        print("  %s %-18s %-36s %s" % ("GAP " if found else "OK  ", binary, "%s cmd/%s" % (repo.name, cmd_pkg), " ".join(sorted(checked)) or "-"), file=out)
    for line in notes + unreadable + gaps:
        print(line, file=out)
    print("required-env: %d gap(s), %d unreadable declaration site(s)" % (len(gaps), len(unreadable)), file=out)
    return 1 if gaps or unreadable else 0


def list_repos(harness_root):
    return sorted({repo.name for _, repo, _, _ in harness_services(harness_root)})


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--harness-root", type=Path, default=HARNESS_ROOT)
    parser.add_argument("--ref", help="git ref of every sibling to read (e.g. origin/develop); default: the working tree")
    parser.add_argument("--list-repos", action="store_true", help="print the sibling repos the registry needs")
    args = parser.parse_args(argv)
    if args.list_repos:
        print("\n".join(list_repos(args.harness_root)))
        return 0
    return audit(args.harness_root, args.ref)


if __name__ == "__main__":
    sys.exit(main())
