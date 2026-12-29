"""Security, RBAC/ACL simulation, and PII masking for CareBridge Lakehouse.

Implements Mission G:
- Policy-driven RBAC/ACL enforcement loaded from config/access_policies.json.
- Separation of duties across ingestion_service, transformation_engineer,
  analytics_reader, and security_auditor.
- Masking/exclusion of sensitive patient attributes (full_name, date_of_birth)
  for analytics-facing outputs.
- Explicit denial of analytics access to restricted raw/quarantine zones with
  structured audit logging.
"""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


class AccessDeniedError(PermissionError):
    """Raised when a role attempts an unauthorized action on a lakehouse zone."""


class SecurityManager:
    """Enforces zone RBAC/ACLs, masks PII, and records security audit events."""

    def __init__(
        self,
        policy_path: str | Path = "config/access_policies.json",
        audit_log_path: str | Path | None = "data/lakehouse/_metadata/security_audit.jsonl",
    ) -> None:
        self.policy_path = Path(policy_path)
        self.policies: dict[str, Any] = json.loads(self.policy_path.read_text(encoding="utf-8"))
        self.audit_log_path = Path(audit_log_path) if audit_log_path else None

    def _log_audit(self, role: str, zone: str, action: str, allowed: bool, reason: str) -> dict[str, Any]:
        event = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "role": role,
            "entra_principal": self.policies["roles"].get(role, {}).get("entra_principal", "unknown"),
            "zone": zone,
            "action": action,
            "decision": "ALLOW" if allowed else "DENY",
            "reason": reason,
        }
        if self.audit_log_path is not None:
            self.audit_log_path.parent.mkdir(parents=True, exist_ok=True)
            with self.audit_log_path.open("a", encoding="utf-8") as f:
                f.write(json.dumps(event) + "\n")
        return event

    def check_access(self, role: str, zone: str, action: str = "read") -> bool:
        """Check whether `role` is permitted to perform `action` ('read' or 'write') on `zone`."""
        roles = self.policies.get("roles", {})
        if role not in roles:
            self._log_audit(role, zone, action, False, f"Unknown role: {role}")
            raise AccessDeniedError(f"Unknown role '{role}'.")

        acl = roles[role].get("zone_acls", {}).get(zone, "---")
        required_bit = "r" if action == "read" else "w"
        if required_bit not in acl:
            reason = f"Role '{role}' lacks '{action}' permission (ACL='{acl}') on zone '{zone}'."
            self._log_audit(role, zone, action, False, reason)
            raise AccessDeniedError(reason)

        self._log_audit(role, zone, action, True, f"ACL='{acl}' permits '{action}' on '{zone}'.")
        return True

    @staticmethod
    def mask_patient_record(record: dict[str, Any], exclude_pii: bool = False) -> dict[str, Any]:
        """Mask or exclude sensitive patient attributes (full_name, date_of_birth)."""
        sanitized = dict(record)
        if exclude_pii:
            sanitized.pop("full_name", None)
            sanitized.pop("date_of_birth", None)
            return sanitized

        if "full_name" in sanitized and sanitized["full_name"]:
            digest = hashlib.sha256(str(sanitized["full_name"]).encode("utf-8")).hexdigest()[:8]
            sanitized["full_name"] = f"REDACTED_{digest}"
        if "date_of_birth" in sanitized and sanitized["date_of_birth"]:
            dob_str = str(sanitized["date_of_birth"])
            sanitized["date_of_birth"] = f"{dob_str[:4]}-**-**" if len(dob_str) >= 4 else "****-**-**"
        return sanitized

    def project_for_role(
        self,
        role: str,
        zone: str,
        records: list[dict[str, Any]],
        exclude_pii: bool = False,
    ) -> list[dict[str, Any]]:
        """Authorize zone read for `role` and mask PII if the role is restricted."""
        self.check_access(role=role, zone=zone, action="read")
        can_view_pii = bool(self.policies["roles"][role].get("can_view_unmasked_pii", False))
        if can_view_pii:
            return [dict(r) for r in records]
        return [self.mask_patient_record(r, exclude_pii=exclude_pii) for r in records]


def simulate_security_controls() -> dict[str, Any]:
    """Demonstrate allowed vs denied access and PII masking for Mission G verification."""
    sec = SecurityManager(audit_log_path=None)
    sample_patient = [
        {
            "patient_id": "PAT-00001",
            "full_name": "Aarav Sharma",
            "date_of_birth": "1988-04-12",
            "city": "Bengaluru",
        }
    ]

    results: dict[str, Any] = {}
    # 1. Analytics reader attempting to read raw zone -> MUST BE DENIED
    try:
        sec.check_access("analytics_reader", "landing/raw", action="read")
        results["analytics_raw_access"] = "UNEXPECTED_ALLOW"
    except AccessDeniedError as exc:
        results["analytics_raw_access"] = f"DENIED: {exc}"

    # 2. Analytics reader reading curated/gold -> ALLOWED with masked/excluded PII
    masked = sec.project_for_role("analytics_reader", "curated/gold", sample_patient, exclude_pii=False)
    results["analytics_gold_masked"] = masked[0]

    # 3. Transformation engineer reading landing/raw -> ALLOWED with unmasked PII
    raw_ok = sec.project_for_role("transformation_engineer", "landing/raw", sample_patient)
    results["etl_raw_access"] = raw_ok[0]
    return results


if __name__ == "__main__":
    print(json.dumps(simulate_security_controls(), indent=2))
