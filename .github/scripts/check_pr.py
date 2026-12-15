"""Check the contributor-facing sections of a GitHub pull request."""

import json
import os
import re
import sys


def errors(title, body):
    if not title.strip() or re.match(r"^(wip|draft|test|todo)\W*$", title, re.I):
        yield "Give the pull request a descriptive title."

    body = re.sub(r"<!--.*?-->", "", body or "", flags=re.S)
    sections = re.split(r"^##[ \t]+(.+)$", body, flags=re.M)
    filled = {
        heading.strip().lower()
        for heading, text in zip(sections[1::2], sections[2::2])
        if re.search(r"\w", text) and text.strip().lower() not in {"todo", "tbd"}
    }
    for heading in ("Summary", "Verification", "Release notes"):
        if heading.lower() not in filled:
            yield f"Fill in the '## {heading}' section of the PR description."


if __name__ == "__main__":
    with open(os.environ["GITHUB_EVENT_PATH"], encoding="utf-8") as event:
        pr = json.load(event)["pull_request"]
    problems = list(errors(pr["title"], pr["body"]))
    for problem in problems:
        print(f"::error::{problem}")
    sys.exit(bool(problems))
