import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


CHECKER = Path(__file__).with_name("comment_check.py")


class CommentCheckTests(unittest.TestCase):
    def run_check(self, files):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            paths = []
            for name, content in files.items():
                path = root / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(content, encoding="utf-8")
                paths.append(str(path))
            return subprocess.run(
                [sys.executable, str(CHECKER), *paths],
                capture_output=True,
                text=True,
                check=False,
            )

    def test_reports_python_javascript_and_css_comments(self):
        result = self.run_check({
            "code.py": "value = 1  # comment\n",
            "code.js": "const value = 1; // comment\nconst x = `${1 /* nested */}`;\n",
            "code.css": "a { color: red; /* comment */ }\n",
        })
        self.assertNotEqual(result.returncode, 0)
        for location in ("code.py:1:", "code.js:1:", "code.js:2:", "code.css:1:"):
            self.assertIn(location, result.stdout)

    def test_accepts_markers_inside_literals_and_shebang(self):
        result = self.run_check({
            "code.py": "#!/usr/bin/env python3\na = '# not a comment'\nb = '''# still a string'''\n",
            "code.js": r'''const url = "https://example.test/a/*b*/";
const re = /https?:\/\/[^/]+/;
const t = `// text ${`/* nested ${1} */`} ${"// string"}`;
''',
            "code.css": 'a { content: "/* text */"; background: url("https://example.test/a/*b*/"); mask: url(https://example.test/a/*b*/); }\n',
        })
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_excludes_documentation_configuration_and_generated_files(self):
        result = self.run_check({
            "docs/example.js": "// documentation\n",
            "starting-thoughts/example.css": "/* reference */\n",
            "node_modules/lib/index.js": "// vendored\n",
            "crates/cockpit/gen/example.py": "# generated\n",
            "example.generated.js": "// generated\n",
            "example.generated.css": "/* generated */\n",
            "tool.config.js": "// configuration\n",
            ".eslintrc.cjs": "// configuration\n",
            ".github/helper.py": "# configuration\n",
            "notes.md": "# documentation\n",
        })
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_fails_when_a_file_cannot_be_read(self):
        result = subprocess.run(
            [sys.executable, str(CHECKER), "/missing/comment-check-test.js"],
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("comment-check-test.js", result.stderr)


if __name__ == "__main__":
    unittest.main()
