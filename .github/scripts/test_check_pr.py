import unittest
from pathlib import Path

from check_pr import errors


class DescriptionTests(unittest.TestCase):
    def test_empty_template(self):
        template = Path(__file__).parents[1] / "pull_request_template.md"
        self.assertEqual(len(list(errors("Fix S3 resume", template.read_text()))), 3)

    def test_missing_body_and_placeholder_title(self):
        self.assertEqual(len(list(errors("WIP", None))), 4)

    def test_filled_template(self):
        body = "## Summary\r\nFix S3 resume\r\n## Verification\r\ncargo test\r\n## Release notes\r\nNone"
        self.assertEqual(list(errors("Fix S3 resume", body)), [])

    def test_comment_and_placeholder_are_empty(self):
        body = "## Summary\n<!-- text -->\n## Verification\nTBD\n## Release notes\nNone"
        self.assertEqual(len(list(errors("Fix S3 resume", body))), 2)
