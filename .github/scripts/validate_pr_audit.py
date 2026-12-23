#!/usr/bin/env python3
"""Validate the Summary audit subsections and behaviour-change label on a PR."""

import json
import os
import re
import sys

BEHAVIOUR_CHANGE_LABEL = "behaviour-change"
COMPONENTS = (
    "Client",
    "HTS",
    "Tables Service",
    "Jobs Service",
    "Optimizer",
)
CHANGE_TYPES = (
    "Behaviour Change",
    "Error Change",
    "New Unreleased Functionality",
)
TEST_LAYERS = (
    "Unit tests",
    "Integration tests",
    "Local Docker integration test",
    "Acceptance / staging tests",
    "N/A",
)


def strip_html_comments(text):
    return re.sub(r"<!--.*?-->", "", text, flags=re.DOTALL)


def extract_subsection(body, heading):
    pattern = re.compile(
        rf"^###\s+{re.escape(heading)}\s*$(.*?)(?=^##|\Z)",
        flags=re.MULTILINE | re.DOTALL,
    )
    match = pattern.search(body)
    return match.group(1) if match else None


def is_checked(section_text, label_prefix):
    pattern = re.compile(
        rf"^\s*-\s*\[[xX]\]\s*{re.escape(label_prefix)}\b",
        flags=re.MULTILINE,
    )
    return bool(pattern.search(section_text))


def find_checked_line(section_text, label_prefix):
    pattern = re.compile(
        rf"^\s*-\s*\[[xX]\]\s*({re.escape(label_prefix)}.*)$",
        flags=re.MULTILINE,
    )
    match = pattern.search(section_text)
    return match.group(1).strip() if match else None


def text_after_marker(section_text, marker):
    idx = section_text.find(marker)
    if idx == -1:
        return ""
    remainder = section_text[idx + len(marker) :]
    return strip_html_comments(remainder).strip()


def validate_pr(body, labels):
    errors = []
    body = body or ""
    label_set = set(labels or [])

    behaviour_section = extract_subsection(body, "Behaviour Change")
    if behaviour_section is None:
        errors.append("Missing required subsection: '### Behaviour Change'.")
    else:
        no_change = is_checked(behaviour_section, "No behaviour change")
        has_change = is_checked(behaviour_section, "Behaviour change")

        if no_change and has_change:
            errors.append(
                "Select only one of 'No behaviour change' or 'Behaviour change'."
            )
        elif not no_change and not has_change:
            errors.append(
                "Select either 'No behaviour change' or 'Behaviour change' under '### Behaviour Change'."
            )
        elif no_change:
            if BEHAVIOUR_CHANGE_LABEL in label_set:
                errors.append(
                    f"Remove the '{BEHAVIOUR_CHANGE_LABEL}' label when 'No behaviour change' is selected."
                )
        else:
            if BEHAVIOUR_CHANGE_LABEL not in label_set:
                errors.append(
                    f"Add the '{BEHAVIOUR_CHANGE_LABEL}' label when 'Behaviour change' is selected."
                )
            if not any(is_checked(behaviour_section, c) for c in COMPONENTS):
                errors.append(
                    "Select at least one affected component: Client, HTS, Tables Service, Jobs Service, or Optimizer."
                )
            if not any(is_checked(behaviour_section, t) for t in CHANGE_TYPES):
                errors.append(
                    "Select at least one Description of Change: Behaviour Change, Error Change, or New Unreleased Functionality."
                )

            rollout_section = extract_subsection(body, "Rollout Safety")
            if rollout_section is None:
                errors.append(
                    "Missing required subsection: '### Rollout Safety' when 'Behaviour change' is selected."
                )
            else:
                yes_line = find_checked_line(rollout_section, "Yes")
                no_disabled = is_checked(rollout_section, "No")
                if yes_line and no_disabled:
                    errors.append(
                        "Select only one of 'Yes' or 'No' for 'Assert the change will roll out disabled'."
                    )
                elif not yes_line and not no_disabled:
                    errors.append(
                        "Select 'Yes' or 'No' for 'Assert the change will roll out disabled' under '### Rollout Safety'."
                    )
                elif yes_line and "`...`" in yes_line:
                    errors.append(
                        "Replace the placeholder `...` with the flag/config name and its default value."
                    )
                elif no_disabled:
                    plan = text_after_marker(
                        rollout_section, "**If No, what is the rollout plan?**"
                    )
                    if not plan:
                        errors.append(
                            "Provide a rollout plan under '**If No, what is the rollout plan?**'."
                        )

    testing_section = extract_subsection(body, "Where Functionality Is Tested")
    if testing_section is None:
        errors.append(
            "Missing required subsection: '### Where Functionality Is Tested'."
        )
    else:
        if not any(is_checked(testing_section, layer) for layer in TEST_LAYERS):
            errors.append(
                "Select at least one option under '### Where Functionality Is Tested'."
            )
        locations = text_after_marker(testing_section, "Test locations:")
        if not locations:
            errors.append(
                "List the test classes, suites, or jobs under 'Test locations:'."
            )

    return errors


def main():
    event_path = os.environ.get("GITHUB_EVENT_PATH")
    if not event_path:
        print("GITHUB_EVENT_PATH is required.", file=sys.stderr)
        return 2

    with open(event_path, "r", encoding="utf-8") as fh:
        event = json.load(fh)

    pr = event.get("pull_request") or {}
    body = pr.get("body") or ""
    labels = [label["name"] for label in pr.get("labels", []) if "name" in label]

    errors = validate_pr(body, labels)
    if errors:
        print("PR Summary audit validation failed:")
        for index, message in enumerate(errors, start=1):
            print(f"{index}. {message}")
        return 1

    print("PR Summary audit validation passed.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
