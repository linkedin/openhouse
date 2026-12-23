import unittest

from validate_pr_audit import validate_pr


VALID_NO_CHANGE_BODY = """## Summary

[Issue](https://github.com/linkedin/openhouse/issues/123) Refactor internal helper.

### Behaviour Change

Select one:
- [x] No behaviour change
- [ ] Behaviour change (add the `behaviour-change` label to this PR)

### Rollout Safety

**Assert the change will roll out disabled:**
- [ ] Yes (flag/config name and default value: `...`)
- [ ] No

**If No, what is the rollout plan?**
<!-- Describe staged rollout, rollback path, and verification signal -->

### Where Functionality Is Tested

- [x] Unit tests
- [ ] Integration tests
- [ ] Local Docker integration test
- [ ] Acceptance / staging tests
- [ ] N/A (explain why)

Test locations:
`services/tables/src/test/java/com/linkedin/openhouse/tables/TablesTest.java`
"""

VALID_BEHAVIOUR_CHANGE_DISABLED_BODY = """## Summary

[Issue](https://github.com/linkedin/openhouse/issues/456) Add new validation error.

### Behaviour Change

Select one:
- [ ] No behaviour change
- [x] Behaviour change (add the `behaviour-change` label to this PR)

**Affected Components:**
- [ ] Client
- [ ] HTS
- [x] Tables Service
- [ ] Jobs Service
- [ ] Optimizer

**Description of Change:**
- [ ] Behaviour Change
- [x] Error Change
- [ ] New Unreleased Functionality

Details (describe before/after user-facing behaviour):
Returns HTTP 400 with InvalidTableException when table property exceeds max length.

### Rollout Safety

**Assert the change will roll out disabled:**
- [x] Yes (flag/config name and default value: `tables.validation.enabled=false`)
- [ ] No

**If No, what is the rollout plan?**
<!-- Describe staged rollout, rollback path, and verification signal -->

### Where Functionality Is Tested

- [x] Unit tests
- [x] Integration tests

Test locations:
`services/tables/src/test/java/com/linkedin/openhouse/tables/TablesValidationTest.java`
"""

VALID_BEHAVIOUR_CHANGE_ENABLED_BODY = """## Summary

[Issue](https://github.com/linkedin/openhouse/issues/789) Update optimizer scheduling.

### Behaviour Change

Select one:
- [ ] No behaviour change
- [x] Behaviour change (add the `behaviour-change` label to this PR)

**Affected Components:**
- [x] Optimizer

**Description of Change:**
- [x] Behaviour Change

### Rollout Safety

**Assert the change will roll out disabled:**
- [ ] Yes (flag/config name and default value: `...`)
- [x] No

**If No, what is the rollout plan?**
Canary on staging cluster for 24h, monitor scheduler error rate, then promote to production.

### Where Functionality Is Tested

- [x] Unit tests

Test locations:
`libs/optimizer/optimizer-core/src/test/java/com/linkedin/openhouse/optimizer/SchedulerTest.java`
"""


class ValidatePrAuditTest(unittest.TestCase):
    def test_valid_no_behaviour_change(self):
        self.assertEqual(validate_pr(VALID_NO_CHANGE_BODY, []), [])

    def test_no_behaviour_change_rejects_behaviour_change_label(self):
        errors = validate_pr(VALID_NO_CHANGE_BODY, ["behaviour-change"])
        self.assertEqual(len(errors), 1)
        self.assertIn("Remove the 'behaviour-change' label", errors[0])

    def test_valid_behaviour_change_rolled_out_disabled(self):
        self.assertEqual(
            validate_pr(VALID_BEHAVIOUR_CHANGE_DISABLED_BODY, ["behaviour-change"]), []
        )

    def test_valid_behaviour_change_with_rollout_plan(self):
        self.assertEqual(
            validate_pr(VALID_BEHAVIOUR_CHANGE_ENABLED_BODY, ["behaviour-change"]), []
        )

    def test_behaviour_change_requires_label(self):
        errors = validate_pr(VALID_BEHAVIOUR_CHANGE_DISABLED_BODY, [])
        self.assertEqual(len(errors), 1)
        self.assertIn("Add the 'behaviour-change' label", errors[0])

    def test_behaviour_change_requires_component_and_change_type(self):
        body = """## Summary

### Behaviour Change
- [ ] No behaviour change
- [x] Behaviour change (add the `behaviour-change` label to this PR)

### Rollout Safety
- [x] Yes (flag/config name and default value: `foo=false`)
- [ ] No

### Where Functionality Is Tested
- [x] Unit tests

Test locations:
`SomeTest.java`
"""
        errors = validate_pr(body, ["behaviour-change"])
        self.assertEqual(len(errors), 2)
        self.assertIn("affected component", errors[0])
        self.assertIn("Description of Change", errors[1])

    def test_rollout_disabled_yes_rejects_placeholder(self):
        body = VALID_BEHAVIOUR_CHANGE_DISABLED_BODY.replace(
            "`tables.validation.enabled=false`", "`...`"
        )
        errors = validate_pr(body, ["behaviour-change"])
        self.assertEqual(len(errors), 1)
        self.assertIn("placeholder", errors[0])

    def test_rollout_disabled_no_requires_rollout_plan(self):
        body = VALID_BEHAVIOUR_CHANGE_ENABLED_BODY.replace(
            "Canary on staging cluster for 24h, monitor scheduler error rate, then promote to production.",
            "<!-- Describe staged rollout -->",
        )
        errors = validate_pr(body, ["behaviour-change"])
        self.assertEqual(len(errors), 1)
        self.assertIn("rollout plan", errors[0])

    def test_missing_test_locations_fails(self):
        body = VALID_NO_CHANGE_BODY.replace(
            "`services/tables/src/test/java/com/linkedin/openhouse/tables/TablesTest.java`",
            "<!-- List test classes -->",
        )
        errors = validate_pr(body, [])
        self.assertEqual(len(errors), 1)
        self.assertIn("Test locations", errors[0])

    def test_selecting_both_behaviour_options_fails(self):
        body = VALID_NO_CHANGE_BODY.replace(
            "- [ ] Behaviour change", "- [x] Behaviour change"
        )
        errors = validate_pr(body, [])
        self.assertEqual(len(errors), 1)
        self.assertIn("Select only one", errors[0])


if __name__ == "__main__":
    unittest.main()
