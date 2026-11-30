from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, Tuple

from .validators import validate_territory_code, validate_period, validate_numeric_value, validate_indicator_code


@dataclass
class QualityRule:
    name: str
    description: str
    validator: Callable[[Any], Tuple[bool, Optional[str]]]
    severity: str = "error"
    applies_to: List[str] = field(default_factory=list)


@dataclass
class QualityRuleSet:
    name: str
    rules: List[QualityRule] = field(default_factory=list)

    def add_rule(self, rule: QualityRule):
        self.rules.append(rule)

    def validate(self, data: Dict[str, Any]) -> List[str]:
        errors = []
        for rule in self.rules:
            if not rule.applies_to or any(field in data for field in rule.applies_to):
                valid, err = rule.validator(data)
                if not valid and err:
                    errors.append(f"[{rule.severity}] {rule.name}: {err}")
        return errors


def get_default_quality_rules() -> QualityRuleSet:
    rule_set = QualityRuleSet(name="default")

    rule_set.add_rule(QualityRule(
        name="territory_code_format",
        description="Territory code must be 7 digits",
        validator=lambda d: validate_territory_code(d.get("territory_code", "")),
        severity="error",
        applies_to=["territory_code"],
    ))

    rule_set.add_rule(QualityRule(
        name="period_format",
        description="Period must be YYYY format",
        validator=lambda d: validate_period(d.get("reference_period", "")),
        severity="error",
        applies_to=["reference_period"],
    ))

    rule_set.add_rule(QualityRule(
        name="indicator_code_valid",
        description="Indicator code must be known",
        validator=lambda d: validate_indicator_code(d.get("indicator_code", "")),
        severity="error",
        applies_to=["indicator_code"],
    ))

    rule_set.add_rule(QualityRule(
        name="numeric_value",
        description="Value must be numeric",
        validator=lambda d: validate_numeric_value(d.get("value"), d.get("indicator_code", ""))[:2],
        severity="error",
        applies_to=["value"],
    ))

    return rule_set