import sys
from pathlib import Path

import tinycss2
import tree_sitter_javascript
import tree_sitter_python
from tree_sitter import Language, Parser


EXCLUDED_PARTS = {
    ".github", ".git", "docs", "starting-thoughts", "node_modules",
    "vendor", "target", "dist", "build", "gen", "generated", "__pycache__",
}
LANGUAGES = {
    ".py": tree_sitter_python,
    ".pyw": tree_sitter_python,
    ".js": tree_sitter_javascript,
    ".mjs": tree_sitter_javascript,
    ".cjs": tree_sitter_javascript,
    ".jsx": tree_sitter_javascript,
    ".css": None,
}


def in_scope(path):
    return (
        path.suffix in LANGUAGES
        and not EXCLUDED_PARTS.intersection(path.parts)
        and ".generated." not in path.name
        and ".min." not in path.name
        and not path.name.endswith((".config.js", ".config.mjs", ".config.cjs"))
        and not (path.name.startswith(".") and path.stem.endswith("rc"))
    )


def main(paths):
    parsers = {}
    failed = False
    for name in paths:
        path = Path(name)
        if not in_scope(path):
            continue
        try:
            source = path.read_bytes()
        except OSError as error:
            print(f"{path}: {error}", file=sys.stderr)
            failed = True
            continue
        module = LANGUAGES[path.suffix]
        if module is None:
            tokens, _ = tinycss2.parse_stylesheet_bytes(source, skip_comments=False)
            nodes = list(reversed(tokens))
            while nodes:
                node = nodes.pop()
                if node.type == "comment":
                    print(f"{path}:{node.source_line}:{node.source_column}: comment is not allowed")
                    failed = True
                else:
                    nodes.extend(reversed(getattr(node, "content", None) or []))
                    nodes.extend(reversed(getattr(node, "arguments", None) or []))
                    nodes.extend(reversed(getattr(node, "prelude", None) or []))
            continue
        if module not in parsers:
            parsers[module] = Parser(Language(module.language()))
        root = parsers[module].parse(source).root_node
        nodes = [root]
        while nodes:
            node = nodes.pop()
            if node.type == "comment":
                if path.suffix in (".py", ".pyw") and node.start_byte == 0 and source.startswith(b"#!"):
                    continue
                row, column = node.start_point
                print(f"{path}:{row + 1}:{column + 1}: comment is not allowed")
                failed = True
            else:
                nodes.extend(reversed(node.children))
    return int(failed)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
