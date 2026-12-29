"""Trim inactive function bodies from goosew's native/units.h layout."""
import re


def prepare_c(code, version):
    # Clang spends over a minute optimizing Scriptw's multi-megabyte
    # builtin emitter. It only runs at deploy time. Keep fetch code optimized.
    if b"clang" in version:
        starts = [m.start() for m in re.finditer(rb"^G_L\d+ g_t\d+ g_fn\d+\(.*\) \{$", code, re.M)]
        for start, end in reversed(list(zip(starts, starts[1:] + [len(code)]))):
            if end - start > 2_000_000:
                code = code[:start] + b"__attribute__((optnone, noinline)) " + code[start:]
    return code


def stage_units(program, code, units):
    # Use the complete program if goosew changes the layout or slice mapping.
    guard = b"\n#if G_IN_UNIT("
    closing = b"\n#endif"
    end = closing + b"\n"
    # Preserve file-dependent macros and unfamiliar spellings of # or a line splice.
    unusual = (b"__FILE", b"__BASE_FILE__", b"%:", b"??=", b"??/")
    if units <= 1 or not code.endswith(end) or any(token in code for token in unusual):
        return {}
    header, *blocks = code.removesuffix(end).split(guard)
    slices = re.search(rb"^#define G_SLICES ([1-9][0-9]{0,5})$", header, re.M)
    if (not blocks or not slices or b"\n#else /* program units */" not in header
            or b"\n#define G_UNIT_OF(slice) ((slice)*G_UNITS/G_SLICES)\n" not in header
            or b"\n#define G_IN_UNIT(slice) (G_UNIT_OF(slice)==G_UNIT)\n" not in header):
        return {}

    count = int(slices[1])
    parts = {name: [header] for name in ("runtime", *range(units))}
    conditional = re.compile(rb"#\s*(?:if|elif|else|endif|/\*)")
    for block in blocks:
        tag = re.match(rb" *(0|[1-9][0-9]{0,5})\)\n", block)
        if not tag or int(tag[1]) >= count or not block.endswith(closing):
            return {}
        active = int(tag[1]) * units // count
        # Keep line numbers, nested conditionals and alternative branches.
        # Let the real C preprocessor verify each removed body is inactive.
        other = block
        lines = block.count(b"\n")
        nested = conditional.search(block, 0, len(block) - len(closing))
        if lines > 1 and not nested and b"\\\n" not in block:
            other = tag[0] + b"#error Unexpected active Goose slice" + b"\n" * (lines - 1) + b"#endif"
        for name, sections in parts.items():
            sections.append(block if name == active else other)

    paths = {name: program.with_name(f"unit-{name}.c") for name in parts}
    for name, sections in parts.items():
        paths[name].write_bytes(guard.join(sections) + end)
    return paths
